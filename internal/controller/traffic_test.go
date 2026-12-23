package controller

import (
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"snooze/controller/internal/api"
)

var traffic = api.Because{Service: "video/encoder"}

// encoderService is a service whose traffic goes through an activator that the test plays.
func (w *world) encoderService() {
	w.t.Helper()
	_, err := w.cs.CoreV1().Pods("video").Create(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "encoder", Labels: map[string]string{"app": "encoder"}},
		Spec: corev1.PodSpec{NodeName: "gpu"}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}, metav1.CreateOptions{})
	check(w.t, err)
	w.policy("encoder", api.WakePolicySpec{Selector: map[string]string{"app": "encoder"}, Service: "encoder",
		QuietTime: metav1.Duration{Duration: 20 * time.Minute}})
}

// report is the activator saying: everything until now is written down.
func (w *world) report() {
	w.t.Helper()
	leases, now := w.cs.CoordinationV1().Leases("snooze-system"), metav1.NewMicroTime(w.now)
	l, err := leases.Get(ctx, api.ActivatorLease, metav1.GetOptions{})
	if err != nil {
		l, err = leases.Create(ctx, &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: api.ActivatorLease}}, metav1.CreateOptions{})
		check(w.t, err)
	}
	l.Spec.RenewTime = &now
	_, err = leases.Update(ctx, l, metav1.UpdateOptions{})
	check(w.t, err)
}

func (w *world) used() {
	w.t.Helper()
	check(w.t, w.c.api.PatchStatus(ctx, api.NewRequest("gpu", traffic).Name, api.WakeRequestStatus{LastActive: &metav1.Time{Time: w.now}}))
}

func TestTrafficEndsAfterTheQuietTime(t *testing.T) {
	w := newWorld(t)
	w.encoderService()
	w.sleep()
	w.request("", traffic, time.Time{})
	w.report()
	w.run(5 * time.Second)
	w.want(Waking, "a connection arrived")
	w.silent = false
	w.run(10 * time.Second)
	w.want(Awake, "it answers")
	w.used()
	last := w.now
	for len(w.requests()) > 0 {
		w.report()
		w.run(10 * time.Second)
	}
	if quiet := w.now.Sub(last); quiet < 20*time.Minute || quiet > 21*time.Minute {
		t.Errorf("ended after %s", quiet)
	}
	w.run(70 * time.Second)
	w.want(Snoozing, "quiet")
}

// If the activator is gone, whatever was in use stays in use until it says otherwise.
func TestSilentActivator(t *testing.T) {
	w := newWorld(t)
	w.encoderService()
	w.request("", traffic, time.Time{})
	w.run(3 * time.Hour) // it never reported at all
	w.want(Awake, "no activator has reported")
	w.used()
	w.report()
	w.run(3 * time.Hour)
	w.want(Awake, "the last report was right after the last use")
	if w.events("ActivatorSilent") == 0 {
		t.Error("no warning")
	}
	w.report() // it is back, and nobody used the service
	w.run(5 * time.Second)
	if len(w.requests()) != 0 {
		t.Error("the request outlived the report")
	}
}

func TestFailedWakeForTrafficWaitsForTheNextCaller(t *testing.T) {
	w := newWorld(t)
	w.encoderService()
	w.sleep()
	w.request("", traffic, time.Time{})
	w.run(tm.Deadline + 10*time.Second)
	w.want(Snoozing, "it never answered")
	if len(w.requests()) != 0 {
		t.Fatal("the callers have given up, but their request is still there")
	}
	w.run(time.Hour)
	w.want(Snoozing, "nobody called")
	w.request("", traffic, time.Time{})
	w.run(5 * time.Second)
	w.want(Waking, "somebody called again, so there is no pause")
}

func TestTrafficWithoutAReason(t *testing.T) {
	t.Run("no policy", func(t *testing.T) {
		w := newWorld(t)
		w.request("", traffic, time.Time{})
		w.pass()
		if len(w.requests()) != 0 {
			t.Error("no policy manages the service")
		}
	})
	t.Run("moved", func(t *testing.T) {
		w := newWorld(t)
		w.encoderService()
		w.request("", traffic, time.Time{})
		w.pass()
		if len(w.requests()) != 1 {
			t.Fatal("ended too early")
		}
		p, err := w.cs.CoreV1().Pods("video").Get(ctx, "encoder", metav1.GetOptions{})
		check(t, err)
		p.Spec.NodeName = "always-on"
		_, err = w.cs.CoreV1().Pods("video").Update(ctx, p, metav1.UpdateOptions{})
		check(t, err)
		w.pass()
		if len(w.requests()) != 0 {
			t.Error("the service runs on another machine")
		}
	})
}
