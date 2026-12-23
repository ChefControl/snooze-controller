package controller

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

// An ordinary awake node: no Job, no cordon, no maintenance condition, gate open.
func awakeNode(t *testing.T) (*fake.Clientset, *Controller) {
	t.Helper()
	cs, c := relabelledNode(true)
	reconcileOnce(t, cs, c) // the repair undoes everything the fixture left behind
	return cs, c
}

func setReady(t *testing.T, cs *fake.Clientset, ready corev1.ConditionStatus) {
	t.Helper()
	ctx := context.Background()
	n, err := cs.CoreV1().Nodes().Get(ctx, "gpu", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for i := range n.Status.Conditions {
		if n.Status.Conditions[i].Type == corev1.NodeReady {
			n.Status.Conditions[i].Status = ready
		}
	}
	if _, err := cs.CoreV1().Nodes().UpdateStatus(ctx, n, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func gate(t *testing.T, cs *fake.Clientset) corev1.ConditionStatus {
	t.Helper()
	p, err := cs.CoreV1().Pods("llm").Get(context.Background(), "llm", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return gateValue(p)
}

// Powered off by hand while awake, then woken by a request.
func TestPoweredOffNodeIsMarkedAndWakes(t *testing.T) {
	cs, c := awakeNode(t)
	setReady(t, cs, corev1.ConditionUnknown)

	// The first silent tick only starts the clock, also right after a controller restart.
	n := reconcileOnce(t, cs, c)
	if got := n.Labels[labelState]; got != string(Awake) {
		t.Fatalf("first silent tick: got %q, want awake", got)
	}
	c.mem["gpu"].SilentSince = time.Now().Add(-tm.Offline)
	n = reconcileOnce(t, cs, c)
	if got := n.Labels[labelState]; got != string(Snoozing) {
		t.Fatalf("silent for %s: got %q, want snoozing", tm.Offline, got)
	}
	if n.Spec.Unschedulable || maintenanceOn(n) {
		t.Error("nothing was suspended, so the node must not be cordoned or in maintenance")
	}
	if got := gate(t, cs); got != corev1.ConditionFalse {
		t.Errorf("gate: got %q, want False", got)
	}

	c.mem["gpu"].WakeAt = time.Now().Add(2 * time.Second) // snooze/since has whole seconds
	if n = reconcileOnce(t, cs, c); n.Labels[labelState] != string(Waking) {
		t.Fatalf("after a request: got %q, want waking", n.Labels[labelState])
	}
	setReady(t, cs, corev1.ConditionTrue)
	n = reconcileOnce(t, cs, c)
	if n.Labels[labelState] != string(Awake) || gate(t, cs) != corev1.ConditionTrue {
		t.Errorf("booted: state %q, gate %q", n.Labels[labelState], gate(t, cs))
	}
}

// Switched back on by hand: no request is needed to return it to awake.
func TestPoweredOffNodeRecoversByItself(t *testing.T) {
	cs, c := awakeNode(t)
	setReady(t, cs, corev1.ConditionUnknown)
	reconcileOnce(t, cs, c)
	c.mem["gpu"].SilentSince = time.Now().Add(-tm.Offline)
	reconcileOnce(t, cs, c)
	setReady(t, cs, corev1.ConditionTrue)
	n := reconcileOnce(t, cs, c)
	if n.Labels[labelState] != string(Awake) || gate(t, cs) != corev1.ConditionTrue {
		t.Errorf("state %q, gate %q; want awake and open", n.Labels[labelState], gate(t, cs))
	}
}

// Separate short gaps must not add up to an outage.
func TestAnsweringResetsTheSilence(t *testing.T) {
	cs, c := awakeNode(t)
	setReady(t, cs, corev1.ConditionUnknown)
	reconcileOnce(t, cs, c)
	c.mem["gpu"].SilentSince = time.Now().Add(-tm.Offline / 2)
	setReady(t, cs, corev1.ConditionTrue)
	reconcileOnce(t, cs, c)
	if !c.mem["gpu"].SilentSince.IsZero() {
		t.Error("the silence was not reset when the node answered")
	}
}
