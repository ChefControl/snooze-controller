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
)

type Kube struct {
	c   kubernetes.Interface
	cfg Config
}

func jobName(node string) string { return "snooze-" + node }

func (k *Kube) patchNodeMeta(ctx context.Context, node string, labels, annos map[string]string) error {
	body, _ := json.Marshal(map[string]any{"metadata": map[string]any{"labels": labels, "annotations": annos}})
	_, err := k.c.CoreV1().Nodes().Patch(ctx, node, types.MergePatchType, body, metav1.PatchOptions{})
	return err
}

// SetState writes the state, when it started and how many wakes in a row have failed, together.
func (k *Kube) SetState(ctx context.Context, node string, s State, now time.Time, failures int) error {
	return k.patchNodeMeta(ctx, node, map[string]string{labelState: string(s)}, map[string]string{
		annoSince:    now.UTC().Format(time.RFC3339Nano),
		annoFailures: strconv.Itoa(failures)})
}

func (k *Kube) Cordon(ctx context.Context, node string, on bool) error {
	body, _ := json.Marshal(map[string]any{"spec": map[string]any{"unschedulable": on}})
	_, err := k.c.CoreV1().Nodes().Patch(ctx, node, types.StrategicMergePatchType, body, metav1.PatchOptions{})
	return err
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

// OtherJobsRunning counts live Job pods on the node outside the controller's namespace.
func (k *Kube) OtherJobsRunning(pods []corev1.Pod) int {
	n := 0
	for _, p := range pods {
		if p.Namespace == k.cfg.Namespace || (p.Status.Phase != corev1.PodRunning && p.Status.Phase != corev1.PodPending) {
			continue
		}
		for _, o := range p.OwnerReferences {
			if o.Kind == "Job" {
				n++
				break
			}
		}
	}
	return n
}

func (k *Kube) GetJob(ctx context.Context, node string) (*batchv1.Job, error) {
	j, err := k.c.BatchV1().Jobs(k.cfg.Namespace).Get(ctx, jobName(node), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	return j, err
}

func (k *Kube) DeleteJob(ctx context.Context, node string) error {
	bg := metav1.DeletePropagationBackground
	err := k.c.BatchV1().Jobs(k.cfg.Namespace).Delete(ctx, jobName(node), metav1.DeleteOptions{PropagationPolicy: &bg})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// CreateJob makes the Snooze Job. It can run only once: no retries, no restarts, and it tolerates
// every taint so it is never evicted and replaced while the node sleeps. It ignores inhibitors, and so
// logins: only a wake request keeps a machine awake.
func (k *Kube) CreateJob(ctx context.Context, node string) error {
	zero := int32(0)
	priv := true
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: jobName(node), Namespace: k.cfg.Namespace,
			Labels: map[string]string{"app.kubernetes.io/name": "snooze-job", "snooze/node": node}},
		Spec: batchv1.JobSpec{
			BackoffLimit: &zero,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app.kubernetes.io/name": "snooze-job", "snooze/node": node}},
				Spec: corev1.PodSpec{
					NodeName:      node,
					HostPID:       true,
					RestartPolicy: corev1.RestartPolicyNever,
					Tolerations:   []corev1.Toleration{{Operator: corev1.TolerationOpExists}},
					Containers: []corev1.Container{{
						Name:            "suspend",
						Image:           k.cfg.JobImage,
						ImagePullPolicy: corev1.PullIfNotPresent,
						Command:         []string{"nsenter", "-t", "1", "-m", "-u", "-i", "-n", "-p", "systemctl", "suspend", "--check-inhibitors=no"},
						SecurityContext: &corev1.SecurityContext{Privileged: &priv},
					}},
				},
			},
		},
	}
	_, err := k.c.BatchV1().Jobs(k.cfg.Namespace).Create(ctx, job, metav1.CreateOptions{})
	return err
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
