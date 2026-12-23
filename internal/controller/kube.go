package controller

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"

	"snooze/controller/internal/api"
	"snooze/controller/internal/relay"
)

type Kube struct {
	c   kubernetes.Interface
	cfg Config
}

const ownJobLabel = "snooze-job"

func jobName(node string) string { return "snooze-" + node }

// patchNode merges labels, annotations and, if set, the cordon in one step. A nil value removes a key.
func (k *Kube) patchNode(ctx context.Context, node string, labels, annos map[string]any, cordon *bool) error {
	meta := map[string]any{"annotations": annos}
	if labels != nil { // a null here would remove every label
		meta["labels"] = labels
	}
	patch := map[string]any{"metadata": meta}
	if cordon != nil {
		patch["spec"] = map[string]any{"unschedulable": *cordon}
	}
	body, err := json.Marshal(patch)
	if err != nil {
		return err
	}
	_, err = k.c.CoreV1().Nodes().Patch(ctx, node, types.MergePatchType, body, metav1.PatchOptions{})
	return err
}

// SetState writes the state, when it started and how many wakes in a row have failed, together.
func (k *Kube) SetState(ctx context.Context, node string, s State, now time.Time, failures int) error {
	return k.patchNode(ctx, node, map[string]any{api.LabelState: string(s)}, map[string]any{
		api.AnnoSince: now.UTC().Format(time.RFC3339Nano),
		annoFailures:  strconv.Itoa(failures)}, nil)
}

// Block keeps new work off a machine: the scheduler stops placing pods on it, and the activator holds
// new connections. It remembers a cordon that was already there, so that waking doesn't lift it.
func (k *Kube) Block(ctx context.Context, n *corev1.Node, now time.Time) error {
	yes := true
	annos := map[string]any{api.AnnoBlocked: now.UTC().Format(time.RFC3339Nano), annoKeepCordon: nil}
	if n.Spec.Unschedulable {
		annos[annoKeepCordon] = "true"
	}
	return k.patchNode(ctx, n.Name, nil, annos, &yes)
}

func (k *Kube) Unblock(ctx context.Context, n *corev1.Node) error {
	cordon := n.Annotations[annoKeepCordon] == "true"
	return k.patchNode(ctx, n.Name, nil, map[string]any{api.AnnoBlocked: nil, annoKeepCordon: nil}, &cordon)
}

func (k *Kube) SetMaintenance(ctx context.Context, node string, on bool, now time.Time) error {
	status, reason, msg := "False", "Awake", "Snooze: node is awake"
	if on {
		status, reason, msg = "True", reasonSnoozing, "Snooze: node is suspended to RAM; it wakes when a wake request names it"
	}
	ts := metav1.NewTime(now)
	body, _ := json.Marshal(map[string]any{"status": map[string]any{"conditions": []any{map[string]any{
		"type": condMaint, "status": status, "reason": reason, "message": msg,
		"lastTransitionTime": ts, "lastHeartbeatTime": ts}}}})
	_, err := k.c.CoreV1().Nodes().Patch(ctx, node, types.StrategicMergePatchType, body, metav1.PatchOptions{}, "status")
	return err
}

func hasGate(p *corev1.Pod) bool {
	for _, g := range p.Spec.ReadinessGates {
		if string(g.ConditionType) == gateAwake {
			return true
		}
	}
	return false
}

func gateValue(p *corev1.Pod) corev1.ConditionStatus {
	for _, c := range p.Status.Conditions {
		if string(c.Type) == gateAwake {
			return c.Status
		}
	}
	return ""
}

func (k *Kube) PodsOnNode(ctx context.Context, node string) ([]corev1.Pod, error) {
	l, err := k.c.CoreV1().Pods("").List(ctx, metav1.ListOptions{FieldSelector: "spec.nodeName=" + node})
	if err != nil {
		return nil, err
	}
	return l.Items, nil
}

// SetGates sets the snooze/awake readiness gate on every gated pod on the node.
// Pods already at the value are skipped.
func (k *Kube) SetGates(ctx context.Context, pods []corev1.Pod, value bool, now time.Time) (int, error) {
	want := corev1.ConditionFalse
	if value {
		want = corev1.ConditionTrue
	}
	n := 0
	for i := range pods {
		p := &pods[i]
		if !hasGate(p) || p.DeletionTimestamp != nil || gateValue(p) == want {
			continue
		}
		body, _ := json.Marshal(map[string]any{"status": map[string]any{"conditions": []any{map[string]any{
			"type": gateAwake, "status": string(want), "lastTransitionTime": metav1.NewTime(now)}}}})
		if _, err := k.c.CoreV1().Pods(p.Namespace).Patch(ctx, p.Name, types.StrategicMergePatchType, body, metav1.PatchOptions{}, "status"); err != nil && !apierrors.IsNotFound(err) {
			return n, fmt.Errorf("gate %s/%s: %w", p.Namespace, p.Name, err)
		}
		n++
	}
	return n, nil
}

// Jobs lists every job in the cluster by namespace/name.
func (k *Kube) Jobs(ctx context.Context) (map[string]*batchv1.Job, error) {
	l, err := k.c.BatchV1().Jobs("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	out := make(map[string]*batchv1.Job, len(l.Items))
	for i := range l.Items {
		out[l.Items[i].Namespace+"/"+l.Items[i].Name] = &l.Items[i]
	}
	return out, nil
}

// GetJob returns one of snooze's own jobs, or nil.
func (k *Kube) GetJob(ctx context.Context, name string) (*batchv1.Job, error) {
	j, err := k.c.BatchV1().Jobs(k.cfg.Namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	return j, err
}

func (k *Kube) DeleteJob(ctx context.Context, name string) error {
	bg := metav1.DeletePropagationBackground
	err := k.c.BatchV1().Jobs(k.cfg.Namespace).Delete(ctx, name, metav1.DeleteOptions{PropagationPolicy: &bg})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

func (k *Kube) CreateJob(ctx context.Context, j *batchv1.Job) error {
	_, err := k.c.BatchV1().Jobs(k.cfg.Namespace).Create(ctx, j, metav1.CreateOptions{})
	return err
}

// ownJob is a job of snooze's own on one machine. It tolerates every taint, and has no access to the
// cluster.
func (k *Kube) ownJob(name, node string, spec corev1.PodSpec) *batchv1.Job {
	no := false
	labels := map[string]string{"app.kubernetes.io/name": ownJobLabel}
	spec.NodeName = node
	spec.RestartPolicy = corev1.RestartPolicyNever
	spec.Tolerations = []corev1.Toleration{{Operator: corev1.TolerationOpExists}}
	spec.AutomountServiceAccountToken = &no
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: k.cfg.Namespace, Labels: labels},
		Spec:       batchv1.JobSpec{Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: spec}},
	}
}

// suspendJob makes the Snooze Job. It can run only once: no retries, no restarts, and it is never
// evicted and replaced while the node sleeps. It ignores inhibitors, and so logins: only a wake
// request keeps a machine awake.
func (k *Kube) suspendJob(node string) *batchv1.Job {
	zero, yes, limit, noGrace := int32(0), true, int64(40), int64(0)
	j := k.ownJob(jobName(node), node, corev1.PodSpec{
		HostPID:                       true,
		TerminationGracePeriodSeconds: &noGrace,
		Containers: []corev1.Container{{
			Name:            "suspend",
			Image:           k.cfg.JobImage,
			ImagePullPolicy: corev1.PullIfNotPresent,
			Command:         []string{"nsenter", "-t", "1", "-m", "-u", "-i", "-n", "-p", "systemctl", "suspend", "--check-inhibitors=no"},
			SecurityContext: &corev1.SecurityContext{Privileged: &yes},
		}},
	})
	// Too late is worse than not at all: after the settle time (45 s) a wake may count, so it must not
	// suspend the machine any more. A slow image pull only means that the machine is found running.
	j.Spec.BackoffLimit, j.Spec.ActiveDeadlineSeconds = &zero, &limit
	return j
}

// LiveRelays lists the zones that have a relay which reported lately. A relay on a machine that can
// itself sleep doesn't count: nothing would be left to wake that machine.
func (k *Kube) LiveRelays(ctx context.Context, nodes []corev1.Node, now time.Time) (map[string]bool, error) {
	l, err := k.c.CoordinationV1().Leases(k.cfg.Namespace).List(ctx, metav1.ListOptions{LabelSelector: api.LabelRelay})
	if err != nil {
		return nil, err
	}
	alive := map[string]bool{}
	for _, r := range l.Items {
		if r.Spec.HolderIdentity != nil && r.Spec.RenewTime != nil && now.Sub(r.Spec.RenewTime.Time).Abs() < relay.Alive {
			alive[*r.Spec.HolderIdentity] = true
		}
	}
	zones := map[string]bool{}
	for _, n := range nodes {
		if z := n.Labels[api.LabelZone]; z != "" && alive[n.Name] && n.Labels[api.LabelEnabled] != "true" {
			zones[z] = true
		}
	}
	return zones, nil
}

// Answering: Ready, and the kubelet renewed its Lease recently. The Ready condition alone
// stays True for up to the grace period after the node goes to sleep. It also returns when that was.
func (k *Kube) Answering(ctx context.Context, n *corev1.Node, now time.Time) (time.Time, bool) {
	l, err := k.c.CoordinationV1().Leases("kube-node-lease").Get(ctx, n.Name, metav1.GetOptions{})
	if err != nil || l.Spec.RenewTime == nil {
		return time.Time{}, false
	}
	ready := false
	for _, c := range n.Status.Conditions {
		if c.Type == corev1.NodeReady && c.Status == corev1.ConditionTrue {
			ready = true
		}
	}
	return l.Spec.RenewTime.Time, ready && now.Sub(l.Spec.RenewTime.Time) < k.cfg.LeaseFreshness
}

// Probe runs a pod's snooze/probe annotation ("http://:8080/v1/chat/completions"; the pod IP is
// filled in), a 1-token generation. Without one it passes.
func (k *Kube) Probe(ctx context.Context, p *corev1.Pod) (bool, string) {
	url := p.Annotations[annoProbe]
	if url == "" || p.DeletionTimestamp != nil {
		return true, ""
	}
	if p.Status.PodIP == "" {
		return false, p.Name + ": no pod IP"
	}
	url = strings.Replace(url, "://:", "://"+p.Status.PodIP+":", 1)
	ctx, cancel := context.WithTimeout(ctx, k.cfg.ProbeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(k.cfg.ProbeBody))
	if err != nil {
		return false, p.Name + ": " + err.Error()
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return false, p.Name + ": " + err.Error()
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false, fmt.Sprintf("%s: HTTP %d", p.Name, resp.StatusCode)
	}
	return true, ""
}

func (k *Kube) Event(ctx context.Context, n *corev1.Node, typ, reason, msg string) {
	b := make([]byte, 6)
	rand.Read(b)
	now := metav1.Now()
	ev := &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Name: n.Name + "." + hex.EncodeToString(b), Namespace: "default"},
		InvolvedObject: corev1.ObjectReference{Kind: "Node", Name: n.Name, UID: n.UID, APIVersion: "v1"},
		Reason:         reason, Message: msg, Type: typ, Count: 1,
		FirstTimestamp: now, LastTimestamp: now,
		Source: corev1.EventSource{Component: "snooze-controller"},
	}
	if _, err := k.c.CoreV1().Events("default").Create(ctx, ev, metav1.CreateOptions{}); err != nil {
		logf("event %s on %s: %v", reason, n.Name, err)
	}
}
