package controller

import (
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"snooze/controller/internal/api"
)

var maintenance = api.Because{Manual: "maintenance"}

// The one rule: awake while a request names it, asleep a minute after the last one is gone.
func TestTheOneRule(t *testing.T) {
	w := newWorld(t)
	w.request("a", maintenance, time.Time{})
	w.request("b", api.Because{Manual: "backup"}, time.Time{})
	w.run(3 * time.Hour)
	w.want(Awake, "two requests")
	w.drop("a")
	w.run(3 * time.Hour)
	w.want(Awake, "one request")
	if r := w.requests()[0]; r.Status.Phase != api.Ready || r.Status.LastActive == nil {
		t.Errorf("status: %+v", r.Status)
	}
	w.drop("b")
	w.run(50 * time.Second)
	w.want(Awake, "less than a minute without requests")
	w.run(20 * time.Second)
	w.want(Snoozing, "a minute without requests")
	n := w.node()
	if w.suspendJob() == nil || !n.Spec.Unschedulable || !maintenanceOn(n) || w.gate() != corev1.ConditionFalse {
		t.Error("the machine was not put to sleep completely")
	}

	w.silent = true
	w.run(time.Hour)
	w.want(Snoozing, "nothing needs it")
	w.request("c", maintenance, time.Time{})
	w.pass()
	w.want(Waking, "a request names it")
	if r := w.requests()[0]; r.Status.Phase != api.Waking {
		t.Errorf("phase %q, want Waking", r.Status.Phase)
	}
	w.run(35 * time.Second)
	w.want(Waking, "it hasn't answered yet")
	w.silent = false
	w.run(10 * time.Second)
	w.want(Awake, "it answers")
	n = w.node()
	if w.suspendJob() != nil || n.Spec.Unschedulable || maintenanceOn(n) || w.gate() != corev1.ConditionTrue {
		t.Error("the sleep was not undone completely")
	}
}

func TestManualRequestEndsByItself(t *testing.T) {
	w := newWorld(t)
	w.request("m", maintenance, t0.Add(time.Hour))
	w.run(59 * time.Minute)
	if len(w.requests()) != 1 {
		t.Fatal("ended early")
	}
	w.run(time.Minute)
	if len(w.requests()) != 0 {
		t.Fatal("outlived its end time")
	}
}

func TestDailyReminder(t *testing.T) {
	w := newWorld(t)
	w.request("m", maintenance, time.Time{})
	w.run(23 * time.Hour)
	if n := w.events("StillAwake"); n != 0 {
		t.Fatalf("%d reminders on the first day", n)
	}
	w.run(2 * time.Hour)
	w.restart() // must not remind again
	w.run(22 * time.Hour)
	if n := w.events("StillAwake"); n != 1 {
		t.Fatalf("%d reminders after a day, want 1", n)
	}
	w.run(2 * time.Hour)
	if n := w.events("StillAwake"); n != 2 {
		t.Fatalf("%d reminders after two days, want 2", n)
	}
}

func TestFailedWakeIsRetriedWithGrowingPauses(t *testing.T) {
	w := newWorld(t)
	w.sleep()
	w.request("m", maintenance, time.Time{})
	var starts []time.Time
	for last := w.events("Waking"); len(starts) < 4; {
		w.run(5 * time.Second)
		if n := w.events("Waking"); n != last {
			last = n
			starts = append(starts, w.now)
		}
		if len(starts) == 2 {
			w.restart() // the count is kept on the machine
		}
	}
	for i, want := range []time.Duration{2 * time.Minute, 4 * time.Minute, 8 * time.Minute} {
		if got := starts[i+1].Sub(starts[i]) - tm.Deadline; got < want || got > want+15*time.Second {
			t.Errorf("pause %d: %s, want about %s", i+1, got, want)
		}
	}
	w.run(tm.Deadline)
	if r := w.requests()[0]; r.Status.Phase != api.Waiting || !strings.Contains(r.Status.Message, "last wake failed") {
		t.Errorf("status while pausing: %+v", r.Status)
	}
	// A new request doesn't wait for the old one's pause.
	w.request("new", maintenance, time.Time{})
	w.run(5 * time.Second)
	w.want(Waking, "a new request")
	// Once awake, the count starts over.
	w.silent = false
	w.run(10 * time.Second)
	if f := w.node().Annotations[annoFailures]; f != "0" {
		t.Errorf("wake-failures = %s after a wake", f)
	}
}

func TestSwitchedOffIsNeverSuspended(t *testing.T) {
	w := newWorld(t)
	w.patchNode(`{"metadata":{"labels":{"snooze/enabled":"false"}}}`)
	w.run(time.Hour)
	w.want(Awake, "snooze/enabled=false")
}

func TestNoMACNeverSleeps(t *testing.T) {
	w := newWorld(t)
	w.patchNode(`{"metadata":{"annotations":{"snooze/mac":null}}}`)
	w.run(59 * time.Minute)
	w.want(Awake, "it could not be woken")
	if n := w.events("CannotWake"); n != 1 {
		t.Errorf("%d warnings in an hour, want 1", n)
	}
}

func TestRequestsForUnknownMachines(t *testing.T) {
	w := newWorld(t)
	r := api.NewRequest("typo", maintenance)
	_, err := w.c.api.CreateRequest(ctx, r)
	check(t, err)
	w.pass()
	if s := w.requests()[0].Status; s.Phase != api.Failed || !strings.Contains(s.Message, "no machine called typo") {
		t.Errorf("status: %+v", s)
	}
}

// Until step 3, a running job only protects a machine that is awake.
func TestRunningJobProtects(t *testing.T) {
	w := newWorld(t)
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "backup-x", Namespace: "apps",
		OwnerReferences: []metav1.OwnerReference{{Kind: "Job", Name: "backup"}}},
		Spec: corev1.PodSpec{NodeName: "gpu"}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	check(t, w.cs.Tracker().Add(p))
	w.run(time.Hour)
	w.want(Awake, "a job is running")
}

// The state label was reset to awake from outside while the machine slept, as an agent re-applying
// its node labels at boot does.
func TestRelabelledWhileAsleep(t *testing.T) {
	w := newWorld(t)
	w.sleep()
	w.patchNode(`{"metadata":{"labels":{"snooze/state":"awake"}}}`)
	w.pass()
	w.want(Snoozing, "it isn't answering")
	if n := w.node(); !n.Spec.Unschedulable || !maintenanceOn(n) || w.suspendJob() == nil {
		t.Error("the cordon, the condition and the Job must stay until it answers")
	}
	w.patchNode(`{"metadata":{"labels":{"snooze/state":"awake"}}}`)
	w.silent = false
	w.pass()
	w.want(Awake, "it answers")
	if n := w.node(); n.Spec.Unschedulable || maintenanceOn(n) || w.suspendJob() != nil || w.c.repairs != 1 {
		t.Error("the snooze was not undone")
	}
}

// Powered off, crashed or unplugged.
func TestSilentMachine(t *testing.T) {
	w := newWorld(t)
	w.request("m", maintenance, time.Time{})
	w.run(time.Minute)
	w.silent = true
	w.run(tm.Offline + 15*time.Second) // the Lease stays fresh for 25 s
	w.want(Awake, "silent for less than a minute")
	w.silent = false
	w.run(5 * time.Second)
	w.silent = true
	w.run(tm.Offline + 15*time.Second)
	w.want(Awake, "short gaps don't add up")
	w.run(15 * time.Second)
	w.want(Waking, "silent for a minute, and needed")
	if n := w.node(); n.Spec.Unschedulable || maintenanceOn(n) {
		t.Error("nothing was suspended, so the node must not be cordoned or in maintenance")
	}
	w.silent = false
	w.run(10 * time.Second)
	w.want(Awake, "it answers")
}

func TestSwitchedOnByHand(t *testing.T) {
	w := newWorld(t)
	w.sleep()
	w.silent = false
	w.run(5 * time.Second)
	w.want(Awake, "found running")
	w.run(40 * time.Second)
	w.want(Awake, "a minute to spare")
	w.run(30 * time.Second)
	w.want(Snoozing, "nothing needs it")
}

// A crash between the label and the Job leaves a machine that is labelled snoozing but runs.
func TestCrashWhileSuspending(t *testing.T) {
	w := newWorld(t)
	check(t, w.c.kube.SetState(ctx, "gpu", Snoozing, w.now, 0))
	check(t, w.c.kube.Cordon(ctx, "gpu", true))
	w.restart()
	w.run(5 * time.Second)
	w.want(Awake, "it never slept")
	if w.node().Spec.Unschedulable {
		t.Error("still cordoned")
	}
}

func TestSuspendJob(t *testing.T) {
	w := newWorld(t)
	check(t, w.c.kube.CreateJob(ctx, "gpu"))
	var j *batchv1.Job = w.suspendJob()
	cmd := strings.Join(j.Spec.Template.Spec.Containers[0].Command, " ")
	if !strings.HasSuffix(cmd, "systemctl suspend --check-inhibitors=no") {
		t.Errorf("logins must not block sleep: %s", cmd)
	}
}
