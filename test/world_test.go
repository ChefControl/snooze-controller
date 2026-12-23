package test

import (
	"context"
	"encoding/json"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/yaml"

	"snooze/controller/internal/api"
	"snooze/controller/internal/controller"
	"snooze/controller/internal/relay"
)

const system = "snooze-system"

// installOnce puts what the chart creates into the API server, except for the pods: this has no
// kubelet to run them.
var installOnce = sync.OnceValue(func() error {
	cs, err := kubernetes.NewForConfig(admin)
	if err != nil {
		return err
	}
	if _, err := cs.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: system}}, metav1.CreateOptions{}); err != nil {
		return err
	}
	out, err := exec.Command("helm", "template", "snooze", chart, "-n", system).Output()
	if err != nil {
		return err
	}
	dyn := dynamicFor(admin)
	for _, doc := range strings.Split(string(out), "\n---") {
		u := &unstructured.Unstructured{}
		if err := yaml.Unmarshal([]byte(doc), &u.Object); err != nil {
			return err
		}
		resource, ok := map[string]string{"ServiceAccount": "serviceaccounts", "ClusterRole": "clusterroles", "ClusterRoleBinding": "clusterrolebindings",
			"Role": "roles", "RoleBinding": "rolebindings"}[u.GetKind()]
		if !ok {
			continue
		}
		gvr := schema.FromAPIVersionAndKind(u.GetAPIVersion(), u.GetKind()).GroupVersion().WithResource(resource)
		ns := u.GetNamespace()
		if ns == "" && !strings.HasPrefix(resource, "cluster") {
			ns = system
		}
		if _, err := dyn.Resource(gvr).Namespace(ns).Create(ctx, u, metav1.CreateOptions{}); err != nil {
			return err
		}
	}
	return nil
})

func install(t *testing.T) {
	t.Helper()
	check(t, installOnce())
}

// as is the connection of one of snooze's service accounts, with exactly the chart's permissions.
func as(account string) *rest.Config {
	c := rest.CopyConfig(admin)
	c.Impersonate = rest.ImpersonationConfig{UserName: "system:serviceaccount:" + system + ":" + account,
		Groups: []string{"system:serviceaccounts", "system:serviceaccounts:" + system, "system:authenticated"}}
	return c
}

var fast = controller.Timing{Grace: time.Second, Block: 300 * time.Millisecond, Settle: time.Second,
	Deadline: 6 * time.Second, Recovery: 2 * time.Second, Offline: 3 * time.Second}

// startController runs a controller until the returned function is called, like a pod that is deleted.
func startController(t *testing.T) (stop func()) {
	t.Helper()
	cs, dyn := clients(t, as("snooze-controller"))
	c := controller.New(controller.Config{Namespace: system, Tick: 100 * time.Millisecond, Timing: fast,
		JobImage: "suspend", Image: "snooze", LeaseFreshness: time.Second}, cs, dyn.Dynamic)
	return background(t, c.Run)
}

func startRelay(t *testing.T, node string, send func(mac string)) (stop func()) {
	t.Helper()
	cs, _ := clients(t, as("snooze-relay"))
	r := relay.New(relay.Config{Node: node, Namespace: system, ResendEvery: 300 * time.Millisecond, ReportEvery: 500 * time.Millisecond,
		Check: 50 * time.Millisecond, Send: func(mac string) error { send(mac); return nil }}, cs)
	return background(t, r.Run)
}

func background(t *testing.T, run func(context.Context)) (stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); run(ctx) }()
	stop = sync.OnceFunc(func() { cancel(); <-done })
	t.Cleanup(stop)
	return stop
}

// machine is a node that behaves like a real one: its kubelet renews a Lease while it is awake, the
// suspend job puts it to sleep, and a wake signal for its MAC address resumes it.
type machine struct {
	t         *testing.T
	cs        kubernetes.Interface
	name, mac string

	mu      sync.Mutex
	asleep  bool
	off     bool // unplugged: no wake signal helps
	signals int
	slept   int
}

func newNode(t *testing.T, name, zone string, labels map[string]string) {
	t.Helper()
	cs, _ := clients(t, admin)
	l := map[string]string{api.LabelZone: zone, corev1.LabelHostname: name}
	for k, v := range labels {
		l[k] = v
	}
	_, err := cs.CoreV1().Nodes().Create(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: l}}, metav1.CreateOptions{})
	check(t, err)
	t.Cleanup(func() { cs.CoreV1().Nodes().Delete(ctx, name, metav1.DeleteOptions{}) })
}

func newMachine(t *testing.T, name, zone, mac string) *machine {
	t.Helper()
	newNode(t, name, zone, map[string]string{api.LabelEnabled: "true"})
	cs, _ := clients(t, admin)
	m := &machine{t: t, cs: cs, name: name, mac: mac}
	_, err := cs.CoreV1().Nodes().Patch(ctx, name, types.StrategicMergePatchType, []byte(
		`{"status":{"nodeInfo":{"bootID":"boot-1"},"conditions":[{"type":"Ready","status":"True"}]}}`), metav1.PatchOptions{}, "status")
	check(t, err)
	_, err = cs.CoordinationV1().Leases("kube-node-lease").Create(ctx, &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: name}}, metav1.CreateOptions{})
	check(t, err)
	background(t, m.live)
	return m
}

// live is the kubelet and the Job controller, as far as snooze can tell.
func (m *machine) live(ctx context.Context) {
	for ; ctx.Err() == nil; time.Sleep(50 * time.Millisecond) {
		m.mu.Lock()
		down := m.asleep || m.off
		m.mu.Unlock()
		if down {
			continue
		}
		renew := metav1.NewMicroTime(time.Now())
		body, _ := json.Marshal(map[string]any{"spec": map[string]any{"renewTime": renew}})
		m.cs.CoordinationV1().Leases("kube-node-lease").Patch(ctx, m.name, types.MergePatchType, body, metav1.PatchOptions{})
		jobs, err := m.cs.BatchV1().Jobs(system).List(ctx, metav1.ListOptions{})
		if err != nil {
			continue
		}
		for i := range jobs.Items {
			j := &jobs.Items[i]
			if j.Spec.Template.Spec.NodeName != m.name || len(j.Status.Conditions) > 0 {
				continue
			}
			if strings.HasPrefix(j.Name, "snooze-lookup-") {
				m.finishLookup(ctx, j)
				continue
			}
			m.finishJob(ctx, j)
			m.mu.Lock()
			m.asleep = true
			m.slept++
			m.mu.Unlock()
		}
	}
}

func (m *machine) finishLookup(ctx context.Context, j *batchv1.Job) {
	result, _ := json.Marshal(map[string]string{"interface": "eth0", "mac": m.mac})
	yes := true
	p, err := m.cs.CoreV1().Pods(system).Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: j.Name + "-" + string(j.UID[:5]), OwnerReferences: []metav1.OwnerReference{
			{APIVersion: "batch/v1", Kind: "Job", Name: j.Name, UID: j.UID, Controller: &yes}}},
		Spec: j.Spec.Template.Spec}, metav1.CreateOptions{})
	if err != nil {
		m.t.Errorf("lookup pod: %v", err)
		return
	}
	p.Status = corev1.PodStatus{Phase: corev1.PodSucceeded, ContainerStatuses: []corev1.ContainerStatus{{Name: "lookup",
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Message: string(result)}}}}}
	if _, err := m.cs.CoreV1().Pods(system).UpdateStatus(ctx, p, metav1.UpdateOptions{}); err != nil {
		m.t.Errorf("lookup pod status: %v", err)
	}
	m.finishJob(ctx, j)
}

func (m *machine) finishJob(ctx context.Context, j *batchv1.Job) {
	now := metav1.Now()
	j.Status.StartTime, j.Status.CompletionTime, j.Status.Succeeded = &now, &now, 1
	for _, c := range []batchv1.JobConditionType{batchv1.JobSuccessCriteriaMet, batchv1.JobComplete} {
		j.Status.Conditions = append(j.Status.Conditions, batchv1.JobCondition{Type: c, Status: corev1.ConditionTrue, LastTransitionTime: now})
	}
	if _, err := m.cs.BatchV1().Jobs(system).UpdateStatus(ctx, j, metav1.UpdateOptions{}); err != nil && !apierrors.IsNotFound(err) && ctx.Err() == nil {
		m.t.Errorf("job status: %v", err)
	}
}

// signal is a wake signal on the machine's network.
func (m *machine) signal(mac string) {
	if mac != m.mac {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.signals++
	if !m.off {
		m.asleep = false
	}
}

func (m *machine) isAsleep() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.asleep
}

// counts says how often it was sent a wake signal, and how often it slept.
func (m *machine) counts() (signals, slept int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.signals, m.slept
}

func (m *machine) set(off bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.off = off
}

func (m *machine) node() *corev1.Node {
	m.t.Helper()
	n, err := m.cs.CoreV1().Nodes().Get(ctx, m.name, metav1.GetOptions{})
	check(m.t, err)
	return n
}

func (m *machine) state() string { return m.node().Labels[api.LabelState] }

// eventually waits until ok, and fails the test if that takes too long.
func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(30 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("timed out: %s", what)
}

// always checks that ok holds for a while.
func always(t *testing.T, d time.Duration, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(30 * time.Millisecond) {
		if !ok() {
			t.Fatalf("not true any more: %s", what)
		}
	}
}
