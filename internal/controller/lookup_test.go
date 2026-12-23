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

const noMAC = `{"metadata":{"annotations":{"snooze/mac":null}}}`

func (w *world) boot(id string) {
	w.t.Helper()
	n := w.node()
	n.Status.NodeInfo.BootID = id
	_, err := w.cs.CoreV1().Nodes().UpdateStatus(ctx, n, metav1.UpdateOptions{})
	check(w.t, err)
}

func (w *world) lookupJob() *batchv1.Job {
	w.t.Helper()
	j, err := w.c.kube.GetJob(ctx, lookupJobName("gpu"))
	check(w.t, err)
	return j
}

// finishLookup does what the Job controller and the machine do: a pod that left result, or a failure.
func (w *world) finishLookup(result string) {
	w.t.Helper()
	j := w.lookupJob()
	if j == nil {
		w.t.Fatal("no lookup job")
	}
	cond := batchv1.JobCondition{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}
	if result != "" {
		cond.Type = batchv1.JobComplete
		yes := true
		check(w.t, w.cs.Tracker().Add(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "lookup-" + string(j.UID), Namespace: "snooze-system",
				OwnerReferences: []metav1.OwnerReference{{Kind: "Job", Name: j.Name, UID: j.UID, Controller: &yes}}},
			Spec: corev1.PodSpec{NodeName: "gpu"},
			Status: corev1.PodStatus{Phase: corev1.PodSucceeded, ContainerStatuses: []corev1.ContainerStatus{{
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Message: result}}}}}}))
	}
	j.Status.Conditions = []batchv1.JobCondition{cond}
	_, err := w.cs.BatchV1().Jobs(j.Namespace).UpdateStatus(ctx, j, metav1.UpdateOptions{})
	check(w.t, err)
}

func TestMACLookup(t *testing.T) {
	w := newWorld(t)
	w.patchNode(noMAC)
	w.boot("one")
	w.pass()
	if w.lookupJob() == nil {
		t.Fatal("a new machine was not looked up")
	}
	w.run(5 * time.Minute)
	w.want(Awake, "the lookup is still running")
	w.finishLookup(`{"interface":"eth0","mac":"02-00-00-00-00-0A"}`)
	w.pass()
	if got := w.node().Annotations[api.AnnoFoundMAC]; got != "02:00:00:00:00:0a" {
		t.Fatalf("found-mac = %q", got)
	}
	if w.lookupJob() != nil || w.node().Labels[api.LabelEnabled] != "true" {
		t.Errorf("the job was left behind, or the labels are damaged: %v", w.node().Labels)
	}
	w.run(time.Minute)
	w.want(Snoozing, "now it can be woken")

	// A wake keeps the boot ID; a restart of the controller changes nothing either.
	w.silent = true
	w.run(5 * time.Minute)
	w.restart()
	w.request("m", maintenance, time.Time{})
	w.run(5 * time.Second)
	w.silent = false
	w.run(time.Minute)
	w.want(Awake, "woken")
	if w.lookupJob() != nil {
		t.Error("looked up again after a wake")
	}

	// A new boot looks again. A failure keeps the last known address, and isn't repeated.
	w.boot("two")
	w.pass()
	w.finishLookup("")
	w.run(time.Minute)
	if got := w.node().Annotations[api.AnnoFoundMAC]; got != "02:00:00:00:00:0a" {
		t.Errorf("found-mac = %q after a failed lookup", got)
	}
	if n := w.events("MACLookupFailed"); n != 1 || w.lookupJob() != nil {
		t.Errorf("%d warnings, job left: %v", n, w.lookupJob() != nil)
	}
}

func TestMACLookupCases(t *testing.T) {
	for _, c := range []struct{ name, result, found, event string }{
		{"wifi", `{"interface":"wlan0","mac":"02:00:00:00:00:0b","wifi":true}`, "02:00:00:00:00:0b", "OnlyWiFi"},
		{"nonsense", `rm -rf /`, "", "MACLookupFailed"},
		{"broadcast", `{"interface":"x","mac":"ff:ff:ff:ff:ff:ff"}`, "", "MACLookupFailed"},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newWorld(t)
			w.boot("one")
			w.pass()
			w.finishLookup(c.result)
			w.pass()
			a := w.node().Annotations
			if a[api.AnnoFoundMAC] != c.found || w.events(c.event) != 1 {
				t.Errorf("found-mac %q, %d %s events", a[api.AnnoFoundMAC], w.events(c.event), c.event)
			}
			if api.MAC(a) != "02:00:00:00:00:01" {
				t.Errorf("the address set by hand doesn't win: %s", api.MAC(a))
			}
		})
	}
}

func TestLookupJobHasNoPrivileges(t *testing.T) {
	j := (&Kube{}).lookupJob("gpu", "one")
	s := j.Spec.Template.Spec
	if s.HostPID || !s.HostNetwork || *s.AutomountServiceAccountToken || s.Containers[0].SecurityContext.Privileged != nil {
		t.Errorf("%+v", s)
	}
}

// A machine only sleeps if it can be woken again.
func TestNeverSleepsWithoutAWayToWake(t *testing.T) {
	for _, c := range []struct {
		name, msg string
		mod       func(*world)
	}{
		{"no zone", "it has no zone", func(w *world) {
			w.patchNode(`{"metadata":{"labels":{"topology.kubernetes.io/zone":null}}}`)
		}},
		{"no MAC", "no MAC address", func(w *world) { w.patchNode(noMAC) }},
		{"no relay in its zone", "no relay in zone site-b", func(w *world) {
			w.patchNode(`{"metadata":{"labels":{"topology.kubernetes.io/zone":"site-b"}}}`)
		}},
		{"the relay is dead", "no relay in zone site-a", func(w *world) { w.alone = true }},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newWorld(t)
			c.mod(w)
			w.run(59 * time.Minute)
			w.want(Awake, c.name)
			if n := w.events("CannotWake"); n != 1 {
				t.Errorf("%d warnings in an hour, want 1", n)
			}
			if p := w.c.mem["gpu"].Problems["CannotWake"]; !strings.Contains(p.msg, c.msg) {
				t.Errorf("warning %q, want %q", p.msg, c.msg)
			}
		})
	}
}

// A relay that runs on a machine that can itself sleep is no relay.
func TestRelayOnASleeper(t *testing.T) {
	w := newWorld(t)
	n, err := w.cs.CoreV1().Nodes().Get(ctx, "always-on", metav1.GetOptions{})
	check(t, err)
	n.Labels[api.LabelEnabled] = "true"
	_, err = w.cs.CoreV1().Nodes().Update(ctx, n, metav1.UpdateOptions{})
	check(t, err)
	w.run(10 * time.Minute)
	w.want(Awake, "nothing always-on could wake it")
}

func TestRelayGoesAway(t *testing.T) {
	w := newWorld(t)
	w.sleep()
	w.alone = true
	w.run(time.Minute)
	if n := w.events("CannotWake"); n != 1 {
		t.Errorf("%d warnings; one is due right away, before anything needs the machine", n)
	}
	w.request("m", maintenance, time.Time{})
	w.run(10 * time.Minute)
	w.want(Snoozing, "nothing can wake it")
	if s := w.requests()[0].Status; s.Phase != api.Waiting || s.Message != "no relay in zone site-a" {
		t.Errorf("status: %+v", s)
	}
	w.alone = false
	w.run(5 * time.Second)
	w.want(Waking, "the relay is back")

	// It dies during the wake. Nothing was tried without it, so there is no pause afterwards.
	w.alone = true
	w.run(tm.Deadline + 5*time.Second)
	w.want(Snoozing, "the wake failed")
	w.alone = false
	w.run(5 * time.Second)
	w.want(Waking, "the relay is back again")
}

// Both jobs run from the small image, so that a machine that sleeps needs no other one. That image has a
// user without rights, and suspending needs root.
func TestJobsOnTheMachineUseTheNodeImage(t *testing.T) {
	k := &Kube{cfg: Config{NodeImage: "node:1"}}
	for name, j := range map[string]*batchv1.Job{"suspend": k.suspendJob("gpu"), "lookup": k.lookupJob("gpu", "one")} {
		if got := j.Spec.Template.Spec.Containers[0].Image; got != "node:1" {
			t.Errorf("%s runs from %q", name, got)
		}
	}
	if s := k.suspendJob("gpu").Spec.Template.Spec.Containers[0].SecurityContext; !*s.Privileged || s.RunAsUser == nil || *s.RunAsUser != 0 {
		t.Errorf("suspend: %+v", s)
	}
}
