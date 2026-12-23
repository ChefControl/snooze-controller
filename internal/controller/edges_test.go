package controller

import (
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stesting "k8s.io/client-go/testing"

	"snooze/controller/internal/api"
)

// versioned makes the fake API server refuse a patch for another version of the object than it has, as
// a real one does. meanwhile runs ahead of each patch. It may change the object, as somebody else would,
// and then returns true.
func (w *world) versioned(resource string, meanwhile func(patch string, o runtime.Object) bool) {
	w.t.Helper()
	version := 100
	w.cs.PrependReactor("patch", resource, func(a k8stesting.Action) (bool, runtime.Object, error) {
		p := a.(k8stesting.PatchAction)
		if p.GetSubresource() != "" {
			return false, nil, nil
		}
		var body struct {
			Metadata struct{ ResourceVersion string }
		}
		check(w.t, json.Unmarshal(p.GetPatch(), &body))
		o, err := w.cs.Tracker().Get(p.GetResource(), p.GetNamespace(), p.GetName())
		check(w.t, err)
		o = o.DeepCopyObject()
		if meanwhile(string(p.GetPatch()), o) {
			o.(metav1.Object).SetResourceVersion("somebody-elses")
			check(w.t, w.cs.Tracker().Update(p.GetResource(), o, p.GetNamespace()))
		}
		have := o.(metav1.Object).GetResourceVersion()
		if v := body.Metadata.ResourceVersion; v != "" && v != have {
			return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: resource}, p.GetName(), errors.New("it was changed"))
		}
		version++
		o.(metav1.Object).SetResourceVersion(strconv.Itoa(version))
		check(w.t, w.cs.Tracker().Update(p.GetResource(), o, p.GetNamespace()))
		return false, nil, nil
	})
}

func (w *world) ports() api.Ports {
	w.t.Helper()
	cm, err := w.cs.CoreV1().ConfigMaps("snooze-system").Get(ctx, api.PortsMap, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	check(w.t, err)
	p, err := api.ReadPorts(cm)
	check(w.t, err)
	return p
}

// The internal service of a long name has a shortened name of its own. It must not be taken for a leftover.
func TestLongServiceNames(t *testing.T) {
	for _, n := range []int{56, 57, 63} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			w := newWorld(t)
			w.activatorPod("192.0.2.20")
			name := strings.Repeat("a", n)
			w.service(name, nil)
			w.policy("p", api.WakePolicySpec{Service: name, Selector: map[string]string{"app": name}})
			for range 3 {
				w.pass()
				if len(w.getService(name).Spec.Selector) != 0 {
					t.Fatal("not managed")
				}
				w.getService(api.InternalService(name)) // fails if it is gone
			}
			w.dropPolicy("p")
			w.run(10 * time.Second)
			if w.getService(name).Spec.Selector["app"] != name {
				t.Error("not given back")
			}
			if _, err := w.cs.CoreV1().Services("video").Get(ctx, api.InternalService(name), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				t.Errorf("the internal service is still there: %v", err)
			}
		})
	}
}

// Kubernetes had already begun to place a pod when the machine was suspended. The job would be frozen.
func TestJobThatLandsDuringTheSuspend(t *testing.T) {
	w := newWorld(t)
	w.job("backup", "")
	w.run(tm.Grace + 10*time.Second)
	w.want(Snoozing, "nothing needs it")
	p := w.jobPod("apps", "backup", corev1.PodPending)
	w.jobStatus("backup", 1, "")
	w.silent = true
	w.run(time.Minute)
	w.want(Waking, "a job is frozen on it")
	w.silent = false
	w.run(time.Minute)
	w.want(Awake, "its job isn't over")
	w.dropPod(p)
	w.jobStatus("backup", 0, "Complete")
	w.run(tm.Grace + 20*time.Second)
	w.want(Snoozing, "the job is over")
}

// Whoever switches a machine off, or cordons it, during the last checks must win.
func TestChangedDuringTheLastChecks(t *testing.T) {
	for _, c := range []struct{ name, patch string }{
		{"switched off", `{"metadata":{"labels":{"snooze/enabled":"false"}}}`},
		{"label removed", `{"metadata":{"labels":{"snooze/enabled":null}}}`},
		{"MAC changed to nonsense", `{"metadata":{"annotations":{"snooze/mac":"typo"}}}`},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newWorld(t)
			w.encoder()
			for !w.blocked() {
				w.run(5 * time.Second)
			}
			w.onAsk = func() { w.onAsk = nil; w.patchNode(c.patch) }
			w.run(5 * time.Second)
			if w.onAsk != nil {
				t.Fatal("the last checks didn't run")
			}
			if w.suspendJob() != nil {
				t.Fatal("suspended all the same")
			}
			w.run(5 * time.Minute)
			w.want(Awake, c.name)
			if w.blocked() || w.node().Spec.Unschedulable {
				t.Error("the block was not undone")
			}
		})
	}
	t.Run("in the very last moment", func(t *testing.T) {
		w := newWorld(t)
		done := false
		w.versioned("nodes", func(patch string, o runtime.Object) bool {
			if done || !strings.Contains(patch, `"snooze/state":"snoozing"`) {
				return false
			}
			done = true
			o.(*corev1.Node).Labels[api.LabelEnabled] = "false"
			return true
		})
		n := w.node()
		n.ResourceVersion = "1"
		check(t, w.cs.Tracker().Update(corev1.SchemeGroupVersion.WithResource("nodes"), n, ""))
		w.run(3 * time.Minute)
		if !done {
			t.Fatal("it never came to the last moment")
		}
		w.want(Awake, "switched off")
		if w.suspendJob() != nil || w.blocked() || w.node().Spec.Unschedulable {
			t.Error("suspended, or the block is still there")
		}
	})
}

// A mistyped address would let it sleep and never wake.
func TestMistypedMAC(t *testing.T) {
	for _, mac := range []string{"invalid", "02:00:00:00:00", "ff:ff:ff:ff:ff:ff", "00:00:00:00:00:00"} {
		t.Run(mac, func(t *testing.T) {
			w := newWorld(t)
			w.patchNode(`{"metadata":{"annotations":{"snooze/mac":"` + mac + `","snooze/found-mac":"02:00:00:00:00:01"}}}`)
			w.run(5 * time.Minute)
			w.want(Awake, mac)
			if p := w.c.mem["gpu"].Problems["CannotWake"]; !strings.Contains(p.msg, "snooze/mac") {
				t.Errorf("%s: warning %q", mac, p.msg)
			}
			w.patchNode(noMAC) // the one that was looked up is good
			w.run(tm.Grace + 10*time.Second)
			w.want(Snoozing, "corrected")
		})
	}
}

// The machine is told to suspend, but it doesn't. That must be said, and not be tried every few minutes.
func TestSuspendThatDoesNothing(t *testing.T) {
	w := newWorld(t)
	var starts []time.Time
	for last := 0; len(starts) < 5 && w.now.Before(t0.Add(3*time.Hour)); {
		w.run(5 * time.Second)
		if n := w.events("Snoozing"); n != last {
			last = n
			starts = append(starts, w.now)
			if len(starts) == 3 {
				w.restart() // the count is kept on the machine
			}
		}
	}
	if len(starts) < 5 {
		t.Fatalf("%d tries in three hours", len(starts))
	}
	for i, want := range []time.Duration{2 * time.Minute, 4 * time.Minute, 8 * time.Minute, 16 * time.Minute} {
		if got := starts[i+1].Sub(starts[i]) - tm.Recovery; got < want || got > want+30*time.Second {
			t.Errorf("pause %d: %s, want about %s", i+1, got, want)
		}
	}
	if w.events("SuspendFailed") == 0 {
		t.Error("no warning")
	}
	// It works again: the count starts over.
	w.silent = true
	w.run(5 * time.Minute)
	w.want(Snoozing, "asleep")
	w.request("m", maintenance, time.Time{})
	w.run(5 * time.Second)
	w.silent = false
	w.run(10 * time.Second)
	w.want(Awake, "requested")
	if f := w.node().Annotations[annoSuspends]; f != "" {
		t.Errorf("suspend-failures = %s after a sleep that worked", f)
	}
}

// After a state change, a machine gets its full quiet time again.
func TestQuietTimeStartsOver(t *testing.T) {
	w := newWorld(t)
	w.sleep()
	w.silent = false
	w.run(5 * time.Second) // switched on by hand
	w.want(Awake, "found running")
	since := w.now
	for !w.blocked() {
		w.run(5 * time.Second)
	}
	if got := w.now.Sub(since); got < tm.Grace {
		t.Errorf("blocked after %s", got)
	}
}

func TestCordonsOfOthers(t *testing.T) {
	t.Run("a step of the wake fails once", func(t *testing.T) {
		w := newWorld(t)
		w.patchNode(`{"spec":{"unschedulable":true}}`)
		w.sleep()
		w.request("m", maintenance, time.Time{})
		w.run(5 * time.Second)
		fail := true
		w.cs.PrependReactor("patch", "nodes", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if fail && a.GetSubresource() == "status" {
				fail = false
				return true, nil, errors.New("the API server is busy")
			}
			return false, nil, nil
		})
		w.silent = false
		w.run(15 * time.Second)
		w.want(Awake, "requested")
		if n := w.node(); fail || !n.Spec.Unschedulable || w.blocked() {
			t.Errorf("failed %v, cordoned %v", !fail, n.Spec.Unschedulable)
		}
	})
	t.Run("cordoned while it was down", func(t *testing.T) {
		w := newWorld(t)
		w.silent = true
		w.run(2 * time.Minute)
		w.want(Snoozing, "crashed")
		w.patchNode(`{"spec":{"unschedulable":true}}`)
		w.silent = false
		w.run(10 * time.Second)
		w.want(Awake, "back")
		if !w.node().Spec.Unschedulable {
			t.Error("somebody else's cordon was lifted")
		}
	})
	t.Run("its own is lifted", func(t *testing.T) {
		w := newWorld(t)
		w.sleep()
		w.silent = false
		w.run(5 * time.Second)
		w.want(Awake, "switched on")
		if w.node().Spec.Unschedulable {
			t.Error("still cordoned")
		}
	})
}

// A pod that is shutting down still finishes its answers.
func TestDrainingPodKeepsItsMachine(t *testing.T) {
	w := newWorld(t)
	w.encoderService()
	p, err := w.cs.CoreV1().Pods("video").Get(ctx, "encoder", metav1.GetOptions{})
	check(t, err)
	next := p.DeepCopy()
	next.Name, next.Spec.NodeName = "encoder-2", "always-on"
	check(t, w.cs.Tracker().Add(next))
	now := metav1.NewTime(w.now)
	p.DeletionTimestamp, p.Finalizers = &now, []string{"x"}
	_, err = w.cs.CoreV1().Pods("video").Update(ctx, p, metav1.UpdateOptions{})
	check(t, err)
	w.request("", traffic, time.Time{})
	w.used()
	w.report()
	w.run(5 * time.Minute)
	w.want(Awake, "the old pod is still at work")
	if len(w.requests()) != 1 || w.events("Snoozing") != 0 {
		t.Fatal("the request ended while the old pod was still at work")
	}
	p.Status.Phase = corev1.PodSucceeded
	_, err = w.cs.CoreV1().Pods("video").UpdateStatus(ctx, p, metav1.UpdateOptions{})
	check(t, err)
	w.run(5 * time.Second)
	if len(w.requests()) != 0 {
		t.Error("held by a pod that is over")
	}
}

// Its last report was sent just before the suspend began.
func TestAnOldHeartbeatIsNoWake(t *testing.T) {
	w := newWorld(t)
	w.run(tm.Grace + 10*time.Second)
	w.want(Snoozing, "idle")
	created := w.suspendJob().CreationTimestamp.Time
	w.request("m", maintenance, time.Time{})
	w.now = created.Add(5 * time.Second)
	w.pass()
	w.want(Waking, "requested")
	w.now = created.Add(30 * time.Second)
	w.pass()
	w.silent = true
	w.now = created.Add(tm.Settle)
	w.pass()
	w.want(Waking, "it has said nothing since the suspend")
	w.silent = false
	w.now = created.Add(tm.Settle + 5*time.Second)
	w.pass()
	w.want(Awake, "it reports again")
}

// Somebody changes the selector in the moment it is taken over, or given back.
func TestSelectorChangesMeanwhile(t *testing.T) {
	w := newWorld(t)
	w.activatorPod("192.0.2.20")
	w.service("encoder", func(s *corev1.Service) { s.ResourceVersion = "1" })
	w.encoderService()
	changed := false
	w.versioned("services", func(patch string, o runtime.Object) bool {
		if changed || !strings.Contains(patch, `"selector":null`) {
			return false
		}
		changed = true
		o.(*corev1.Service).Spec.Selector = map[string]string{"app": "v2"}
		return true
	})
	w.pass()
	if !changed || w.getService("encoder").Spec.Selector["app"] != "v2" {
		t.Fatal("the change was overwritten")
	}
	w.pass()
	if s := w.getService("encoder"); len(s.Spec.Selector) != 0 || !strings.Contains(s.Annotations[annoSelector], "v2") {
		t.Fatalf("not taken over with the new selector: %v %v", s.Spec.Selector, s.Annotations)
	}
	w.dropPolicy("encoder")
	w.pass()
	if got := w.getService("encoder").Spec.Selector["app"]; got != "v2" {
		t.Errorf("given back with %q", got)
	}
}

// Only the controller's own table says who has which port, whatever the slices in the namespaces say.
func TestPortsCannotBeTakenOver(t *testing.T) {
	w := newWorld(t)
	w.activatorPod("192.0.2.20")
	for _, name := range []string{"a", "b"} {
		w.service(name, nil)
		w.policy(name, api.WakePolicySpec{Service: name, Selector: map[string]string{"app": name}})
	}
	w.pass()
	mine := w.ports()["video/a"]["http"].Number
	s := w.slice("b-activator")
	s.Ports[0].Port = &mine
	_, err := w.cs.DiscoveryV1().EndpointSlices("video").Update(ctx, s, metav1.UpdateOptions{})
	check(t, err)
	check(t, w.cs.Tracker().Add(&discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{Name: "c-activator", Namespace: "video",
		Labels: map[string]string{discoveryv1.LabelServiceName: "c", api.LabelManagedBy: api.ManagedBy}},
		Ports: []discoveryv1.EndpointPort{{Port: &mine}}}))
	w.restart()
	w.pass()
	ports := w.ports()
	if got := ports["video/a"]["http"].Number; got != mine || len(ports) != 2 {
		t.Errorf("a had port %d, now: %v", mine, ports)
	}
	if got := *w.slice("b-activator").Ports[0].Port; got == mine || got != ports["video/b"]["http"].Number {
		t.Errorf("b leads to port %d, the table says %v", got, ports)
	}

	// Damage to the table itself: a port twice, and one that isn't the activator's to use.
	cm, err := w.cs.CoreV1().ConfigMaps("snooze-system").Get(ctx, api.PortsMap, metav1.GetOptions{})
	check(t, err)
	cm.Data = api.Ports{"video/a": {"http": {Number: 22}}, "video/b": {"http": {Number: mine}}, "video/gone": {"http": {Number: mine}}}.Data()
	_, err = w.cs.CoreV1().ConfigMaps("snooze-system").Update(ctx, cm, metav1.UpdateOptions{})
	check(t, err)
	w.pass()
	seen := map[int32]string{}
	for _, key := range slices.Sorted(maps.Keys(w.ports())) {
		n := w.ports()[key]["http"].Number
		if n < firstPort || n > lastPort || seen[n] != "" {
			t.Errorf("%s has port %d, as has %q", key, n, seen[n])
		}
		seen[n] = key
	}
	if len(seen) != 2 {
		t.Errorf("ports: %v", w.ports())
	}

	w.dropPolicy("a")
	w.pass()
	if _, still := w.ports()["video/a"]; still {
		t.Error("the port of a service that was given back is still taken")
	}
}

// A relay may write Leases in snooze's namespace. None of them may pass for the activator's report.
func TestLeasesAreNoReport(t *testing.T) {
	w := newWorld(t)
	w.encoderService()
	w.request("", traffic, time.Time{})
	w.used()
	w.report()
	lease, err := w.cs.CoordinationV1().Leases("snooze-system").Get(ctx, "snooze-relay-always-on", metav1.GetOptions{})
	check(t, err)
	lease.Name = api.ReportMap
	future := metav1.NewMicroTime(w.now.Add(24 * time.Hour))
	lease.Spec.RenewTime = &future
	check(t, w.cs.Tracker().Add(lease))
	w.run(10 * time.Second)
	if len(w.requests()) != 1 {
		t.Error("a Lease ended a traffic request")
	}
}

// The upgrade guide looks for the address while the machine is switched off.
func TestLookupWhileSwitchedOff(t *testing.T) {
	w := newWorld(t)
	w.patchNode(noMAC)
	w.patchNode(`{"metadata":{"labels":{"snooze/enabled":"false"}}}`)
	w.boot("one")
	w.pass()
	w.finishLookup(`{"interface":"eth0","mac":"02:00:00:00:00:0a"}`)
	w.pass()
	if got := w.node().Annotations[api.AnnoFoundMAC]; got != "02:00:00:00:00:0a" {
		t.Errorf("found-mac = %q", got)
	}
	// Without the label it is none of snooze's business.
	w.patchNode(`{"metadata":{"labels":{"snooze/enabled":null}}}`)
	w.boot("two")
	w.pass()
	if w.lookupJob() != nil {
		t.Error("looked up a machine without the label")
	}
}
