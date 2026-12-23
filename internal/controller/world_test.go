package controller

import (
	"context"
	"io"
	"log"
	"os"
	"sync"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	dynfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"snooze/controller/internal/api"
)

var ctx = context.Background()

func TestMain(m *testing.M) {
	log.SetOutput(io.Discard)
	os.Exit(m.Run())
}

// world is a fake cluster with one machine, "gpu", and a clock that only moves when told to.
type world struct {
	t      *testing.T
	cs     *fake.Clientset
	dyn    *dynfake.FakeDynamicClient
	c      *Controller
	now    time.Time
	silent bool // the machine renews no Lease
	alone  bool // the relay doesn't either

	mu      sync.Mutex
	busy    bool // what the encoder pod answers
	problem string
	asks    int
	onAsk   func()
}

func newWorld(t *testing.T) *world {
	t.Helper()
	t.Parallel()
	w := &world{t: t, now: t0}
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu",
			Labels:      map[string]string{api.LabelEnabled: "true", api.LabelZone: "site-a"},
			Annotations: map[string]string{api.AnnoMAC: "02:00:00:00:00:01"}},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
	}
	always := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "always-on", Labels: map[string]string{api.LabelZone: "site-a"}}}
	holder := "always-on"
	relayLease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: "snooze-relay-always-on", Namespace: "snooze-system",
		Labels: map[string]string{api.LabelRelay: "true"}}, Spec: coordinationv1.LeaseSpec{HolderIdentity: &holder}}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "llm", Namespace: "llm"},
		Spec:       corev1.PodSpec{NodeName: "gpu", ReadinessGates: []corev1.PodReadinessGate{{ConditionType: gateAwake}}},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: "gpu", Namespace: "kube-node-lease"}}
	w.cs = fake.NewSimpleClientset(node, always, relayLease, pod, lease)
	w.dyn = dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{api.WakeRequests: "WakeRequestList", api.WakePolicies: "WakePolicyList"})
	// What a real API server does on create.
	w.cs.PrependReactor("create", "*", func(a k8stesting.Action) (bool, runtime.Object, error) {
		o := a.(k8stesting.CreateAction).GetObject().(metav1.Object)
		if ts := o.GetCreationTimestamp(); ts.IsZero() {
			o.SetCreationTimestamp(metav1.NewTime(w.now))
			o.SetUID(uuid.NewUUID())
		}
		return false, nil, nil
	})
	w.dyn.PrependReactor("create", "*", func(a k8stesting.Action) (bool, runtime.Object, error) {
		u := a.(k8stesting.CreateAction).GetObject().(*unstructured.Unstructured)
		u.SetCreationTimestamp(metav1.NewTime(w.now))
		u.SetUID(uuid.NewUUID())
		return false, nil, nil
	})
	w.restart()
	return w
}

// restart gives the cluster a new controller that remembers nothing.
func (w *world) restart() {
	w.c = New(Config{Namespace: "snooze-system", Tick: 5 * time.Second, DefaultAfter: 20 * time.Minute,
		LeaseFreshness: 25 * time.Second, Timing: tm,
		MetricsURL: noTraefik(w.t), Entrypoint: "snooze"}, w.cs, w.dyn)
	w.c.now = func() time.Time { return w.now }
	w.c.started = w.now
	w.c.askBusy = func(context.Context, string) (bool, string) {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.asks++
		if w.onAsk != nil {
			w.onAsk()
		}
		return w.busy || w.problem != "", w.problem
	}
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func (w *world) pass() {
	w.t.Helper()
	if !w.silent {
		w.renew("kube-node-lease", "gpu")
	}
	if !w.alone {
		w.renew("snooze-system", "snooze-relay-always-on")
	}
	w.c.Pass(ctx)
	w.c.asking.Wait() // so that a test sees the answers on the next pass
}

func (w *world) renew(ns, name string) {
	w.t.Helper()
	l, err := w.cs.CoordinationV1().Leases(ns).Get(ctx, name, metav1.GetOptions{})
	check(w.t, err)
	now := metav1.NewMicroTime(w.now)
	l.Spec.RenewTime = &now
	_, err = w.cs.CoordinationV1().Leases(ns).Update(ctx, l, metav1.UpdateOptions{})
	check(w.t, err)
}

// run lets d go by, with a pass every tick, or every 30 seconds to get through long stretches.
func (w *world) run(d time.Duration) {
	w.t.Helper()
	step := 5 * time.Second
	if d >= 10*time.Minute {
		step = 30 * time.Second
	}
	for end := w.now.Add(d); w.now.Before(end); {
		w.now = w.now.Add(step)
		w.pass()
	}
}

func (w *world) node() *corev1.Node {
	w.t.Helper()
	n, err := w.cs.CoreV1().Nodes().Get(ctx, "gpu", metav1.GetOptions{})
	check(w.t, err)
	return n
}

func (w *world) patchNode(body string) {
	w.t.Helper()
	_, err := w.cs.CoreV1().Nodes().Patch(ctx, "gpu", types.MergePatchType, []byte(body), metav1.PatchOptions{})
	check(w.t, err)
}

func (w *world) want(s State, why string) {
	w.t.Helper()
	got := State(w.node().Labels[api.LabelState])
	if got == "" {
		got = Awake
	}
	if got != s {
		w.t.Fatalf("%s: machine is %q, want %q", why, got, s)
	}
}

func (w *world) request(name string, b api.Because, until time.Time) {
	w.t.Helper()
	r := api.NewRequest("gpu", b)
	if name != "" {
		r.Name = name
	}
	if !until.IsZero() {
		r.Spec.Until = &metav1.Time{Time: until}
	}
	_, err := w.c.api.CreateRequest(ctx, r)
	check(w.t, err)
}

func (w *world) requests() []api.WakeRequest {
	w.t.Helper()
	l, err := w.c.api.ListRequests(ctx)
	check(w.t, err)
	return l
}

func (w *world) drop(name string) {
	w.t.Helper()
	check(w.t, w.dyn.Resource(api.WakeRequests).Delete(ctx, name, metav1.DeleteOptions{}))
}

func (w *world) events(reason string) int {
	w.t.Helper()
	l, err := w.cs.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	check(w.t, err)
	n := 0
	for _, e := range l.Items {
		if e.Reason == reason {
			n++
		}
	}
	return n
}

func (w *world) suspendJob() *batchv1.Job {
	w.t.Helper()
	j, err := w.c.kube.GetJob(ctx, jobName("gpu"))
	check(w.t, err)
	return j
}

func (w *world) gate() corev1.ConditionStatus {
	w.t.Helper()
	p, err := w.cs.CoreV1().Pods("llm").Get(ctx, "llm", metav1.GetOptions{})
	check(w.t, err)
	return gateValue(p)
}

// sleep runs an idle machine until it is asleep and silent.
func (w *world) sleep() {
	w.t.Helper()
	w.run(tm.Grace + 10*time.Second)
	w.want(Snoozing, "idle")
	w.silent = true
	w.run(5 * time.Minute)
	w.want(Snoozing, "asleep")
}
