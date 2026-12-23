package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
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

// nodePatch is what to change on a node in one step. A nil value removes a key.
type nodePatch struct {
	labels, annos map[string]any
	cordon        *bool  // nil: leave it
	version       string // if set, the node must not have changed since
}

func (k *Kube) patchNode(ctx context.Context, node string, p nodePatch) error {
	meta := map[string]any{"annotations": p.annos}
	if p.labels != nil { // a null here would remove every label
		meta["labels"] = p.labels
	}
	if p.version != "" {
		meta["resourceVersion"] = p.version
	}
	patch := map[string]any{"metadata": meta}
	if p.cordon != nil {
		patch["spec"] = map[string]any{"unschedulable": *p.cordon}
	}
	body, err := json.Marshal(patch)
	if err != nil {
		return err
	}
	_, err = k.c.CoreV1().Nodes().Patch(ctx, node, types.MergePatchType, body, metav1.PatchOptions{})
	return err
}

// statePatch holds the state, when it started and how many wakes in a row have failed.
func statePatch(s State, now time.Time, failures int) nodePatch {
	return nodePatch{labels: map[string]any{api.LabelState: string(s)}, annos: map[string]any{
		api.AnnoSince: now.UTC().Format(time.RFC3339Nano),
		annoFailures:  strconv.Itoa(failures)}}
}

func (k *Kube) SetState(ctx context.Context, node string, s State, now time.Time, failures int) error {
	return k.patchNode(ctx, node, statePatch(s, now, failures))
}

// SetAwake marks a machine as awake and lifts everything that held new work off, all in one step: what
// says whether the cordon is snooze's own goes away together with the cordon.
func (k *Kube) SetAwake(ctx context.Context, n *corev1.Node, now time.Time, failedSuspends int) error {
	p := statePatch(Awake, now, 0)
	p.annos[api.AnnoBlocked], p.annos[annoKeepCordon], p.annos[annoSuspends] = nil, nil, nil
	if failedSuspends > 0 {
		p.annos[annoSuspends] = strconv.Itoa(failedSuspends)
	}
	// Without a block, a cordon is somebody else's. Version 0.3 had no block, only the condition.
	if n.Annotations[api.AnnoBlocked] != "" || maintenanceOn(n) {
		p.cordon = cordonBefore(n)
	}
	return k.patchNode(ctx, n.Name, p)
}

// Block keeps new work off a machine: the scheduler stops placing pods on it, and the activator holds
// new connections. It remembers a cordon that was already there, so that waking doesn't lift it.
func (k *Kube) Block(ctx context.Context, n *corev1.Node, now time.Time) error {
	yes := true
	annos := map[string]any{api.AnnoBlocked: now.UTC().Format(time.RFC3339Nano), annoKeepCordon: nil}
	if n.Spec.Unschedulable {
		annos[annoKeepCordon] = "true"
	}
	return k.patchNode(ctx, n.Name, nodePatch{annos: annos, cordon: &yes})
}

// cordonBefore: whether a blocked machine was cordoned before the block.
func cordonBefore(n *corev1.Node) *bool {
	c := n.Annotations[annoKeepCordon] == "true"
	return &c
}

func (k *Kube) Unblock(ctx context.Context, n *corev1.Node) error {
	return k.patchNode(ctx, n.Name, nodePatch{annos: map[string]any{api.AnnoBlocked: nil, annoKeepCordon: nil}, cordon: cordonBefore(n)})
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

// OpenGates opens the snooze/awake readiness gate of the pods that have one. Version 0.3 closed it while
// a machine slept. Nothing needs it any more, but a pod that still has it is only ready once it is open.
func (k *Kube) OpenGates(ctx context.Context, pods []corev1.Pod, now time.Time) error {
	for i := range pods {
		p := &pods[i]
		if !hasGate(p) || p.DeletionTimestamp != nil || gateValue(p) == corev1.ConditionTrue {
			continue
		}
		body, _ := json.Marshal(map[string]any{"status": map[string]any{"conditions": []any{map[string]any{
			"type": gateAwake, "status": "True", "lastTransitionTime": metav1.NewTime(now)}}}})
		if _, err := k.c.CoreV1().Pods(p.Namespace).Patch(ctx, p.Name, types.StrategicMergePatchType, body, metav1.PatchOptions{}, "status"); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("gate %s/%s: %w", p.Namespace, p.Name, err)
		}
	}
	return nil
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
	zero, yes, limit, noGrace, root := int32(0), true, int64(40), int64(0), int64(0)
	j := k.ownJob(jobName(node), node, corev1.PodSpec{
		HostPID:                       true,
		TerminationGracePeriodSeconds: &noGrace,
		Containers: []corev1.Container{{
			Name:            "suspend",
			Image:           k.cfg.NodeImage,
			ImagePullPolicy: corev1.PullIfNotPresent,
			Command:         []string{"nsenter", "-t", "1", "-m", "-u", "-i", "-n", "-p", "systemctl", "suspend", "--check-inhibitors=no"},
			SecurityContext: &corev1.SecurityContext{Privileged: &yes, RunAsUser: &root}, // the image's own user isn't root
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

// ActivatorReport is when the activator last reported, by its own clock; zero if it never did.
func (k *Kube) ActivatorReport(ctx context.Context) (time.Time, error) {
	cm, err := k.c.CoreV1().ConfigMaps(k.cfg.Namespace).Get(ctx, api.ReportMap, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, err
	}
	t, _ := time.Parse(time.RFC3339, cm.Data[api.ReportKey]) // unreadable is as good as none
	return t, nil
}

// Event records something about a machine.
func (k *Kube) Event(ctx context.Context, n *corev1.Node, typ, reason, msg string) {
	k.event(ctx, corev1.ObjectReference{Kind: "Node", Name: n.Name, UID: n.UID, APIVersion: "v1"}, typ, reason, msg)
}

func (k *Kube) event(ctx context.Context, about corev1.ObjectReference, typ, reason, msg string) {
	now, ns := metav1.Now(), about.Namespace
	if ns == "" {
		ns = metav1.NamespaceDefault
	}
	ev := &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Name: api.Name(about.Name, 253, now.Format(time.RFC3339Nano), reason), Namespace: ns},
		InvolvedObject: about, Reason: reason, Message: msg, Type: typ, Count: 1,
		FirstTimestamp: now, LastTimestamp: now,
		Source: corev1.EventSource{Component: "snooze-controller"},
	}
	if _, err := k.c.CoreV1().Events(ns).Create(ctx, ev, metav1.CreateOptions{}); err != nil {
		logf("event %s on %s: %v", reason, about.Name, err)
	}
}
