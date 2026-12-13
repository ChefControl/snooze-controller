package controller

import (
	"context"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

// A node that was suspended (state snoozing, cordoned, MaintenanceInProgress, Job, gates closed)
// and then had its state label reset to awake from outside, as an agent re-applying its node labels
// at boot does.
func relabelledNode(answering bool) (*fake.Clientset, *Controller) {
	now := time.Now()
	ready := corev1.ConditionFalse
	if answering {
		ready = corev1.ConditionTrue
	}
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu",
			Labels:      map[string]string{labelEnabled: "true", labelState: string(Awake)},
			Annotations: map[string]string{annoSince: now.Add(-20 * time.Hour).UTC().Format(time.RFC3339)}},
		Spec: corev1.NodeSpec{Unschedulable: true},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{
			{Type: corev1.NodeReady, Status: ready},
			{Type: condMaint, Status: corev1.ConditionTrue, Reason: reasonSnoozing},
		}},
	}
	renew := metav1.NewMicroTime(now)
	lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: "gpu", Namespace: "kube-node-lease"},
		Spec: coordinationv1.LeaseSpec{RenewTime: &renew}}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "llm", Namespace: "llm"},
		Spec:       corev1.PodSpec{NodeName: "gpu", ReadinessGates: []corev1.PodReadinessGate{{ConditionType: gateAwake}}},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: gateAwake, Status: corev1.ConditionFalse}}},
	}
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: jobName("gpu"), Namespace: "snooze-system",
		CreationTimestamp: metav1.NewTime(now.Add(-20 * time.Hour))}}
	cs := fake.NewSimpleClientset(node, lease, pod, job)
	cfg := Config{Namespace: "snooze-system", DefaultAfter: 20 * time.Minute, Location: time.UTC,
		LeaseFreshness: 25 * time.Second, Timing: tm}
	c, err := New(cfg, cs)
	if err != nil {
		panic(err)
	}
	return cs, c
}

func reconcileOnce(t *testing.T, cs *fake.Clientset, c *Controller) *corev1.Node {
	t.Helper()
	ctx := context.Background()
	n, err := cs.CoreV1().Nodes().Get(ctx, "gpu", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.reconcile(ctx, n, 0, true); err != nil {
		t.Fatal(err)
	}
	n, _ = cs.CoreV1().Nodes().Get(ctx, "gpu", metav1.GetOptions{})
	return n
}

func TestRepairUndoesTheWholeSnooze(t *testing.T) {
	cs, c := relabelledNode(true)
	n := reconcileOnce(t, cs, c)
	ctx := context.Background()

	if j, _ := c.kube.GetJob(ctx, "gpu"); j != nil {
		t.Error("the Snooze Job is still there")
	}
	if n.Spec.Unschedulable {
		t.Error("the node is still cordoned")
	}
	if maintenanceOn(n) {
		t.Error("MaintenanceInProgress is still True")
	}
	if got := n.Labels[labelState]; got != string(Awake) {
		t.Errorf("state label: got %q", got)
	}
	p, _ := cs.CoreV1().Pods("llm").Get(ctx, "llm", metav1.GetOptions{})
	if gateValue(p) != corev1.ConditionTrue {
		t.Errorf("readiness gate: got %q, want True", gateValue(p))
	}
	if c.repairs != 1 {
		t.Errorf("repairs: got %d", c.repairs)
	}
	// Repaired, the next tick is an ordinary awake node.
	if n2 := reconcileOnce(t, cs, c); n2.Spec.Unschedulable || n2.Labels[labelState] != string(Awake) {
		t.Error("the second tick changed the repaired node")
	}
}

func TestNotAnsweringIsHandedBackAsSnoozing(t *testing.T) {
	cs, c := relabelledNode(false)
	n := reconcileOnce(t, cs, c)

	if got := n.Labels[labelState]; got != string(Snoozing) {
		t.Errorf("state label: got %q, want snoozing", got)
	}
	if !n.Spec.Unschedulable || !maintenanceOn(n) {
		t.Error("cordon and condition must stay while the node is not answering")
	}
	if j, _ := c.kube.GetJob(context.Background(), "gpu"); j == nil {
		t.Error("the Job must stay until the node is awake")
	}
}
