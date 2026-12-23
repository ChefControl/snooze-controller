package controller

import (
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic"
	k8stesting "k8s.io/client-go/testing"

	"snooze/controller/internal/api"
)

func (w *world) policies() dynamic.ResourceInterface {
	return w.dyn.Resource(api.WakePolicies).Namespace("video")
}

func (w *world) dropPolicy(name string) {
	w.t.Helper()
	check(w.t, w.policies().Delete(ctx, name, metav1.DeleteOptions{}))
}

// untouched: nothing of snooze is left on the service, and it leads to its pods.
func (w *world) untouched(name string) {
	w.t.Helper()
	s := w.getService(name)
	if s.Spec.Selector["app"] != name || len(s.Labels) > 0 || len(s.Annotations) > 0 {
		w.t.Errorf("service %s: selector %v, labels %v, annotations %v", name, s.Spec.Selector, s.Labels, s.Annotations)
	}
	if w.slice(name+"-activator") != nil {
		w.t.Errorf("service %s still leads to the activator too", name)
	}
	if _, err := w.cs.CoreV1().Services("video").Get(ctx, name+"-snooze", metav1.GetOptions{}); err == nil {
		w.t.Errorf("the internal service of %s was left behind", name)
	}
}

// Wherever a take-over stops, deleting the policy undoes it.
func TestUndoesAnInterruptedTakeOver(t *testing.T) {
	t.Run("no activator yet", func(t *testing.T) {
		w := newWorld(t)
		w.service("encoder", nil)
		w.encoderService()
		w.pass()
		w.dropPolicy("encoder")
		w.pass()
		w.untouched("encoder")
	})
	for _, what := range [][2]string{{"patch", "services"}, {"create", "services"}, {"create", "endpointslices"}} {
		for nth := 1; nth <= 2; nth++ {
			t.Run(what[0]+" "+what[1], func(t *testing.T) {
				w := newWorld(t)
				w.activatorPod("192.0.2.20")
				w.service("encoder", nil)
				calls, failing := 0, true
				w.cs.PrependReactor(what[0], what[1], func(k8stesting.Action) (bool, runtime.Object, error) {
					calls++
					return failing && calls >= nth, nil, errors.New("no")
				})
				w.encoderService()
				w.pass()
				failing = false
				w.dropPolicy("encoder")
				w.pass()
				w.untouched("encoder")
			})
		}
	}
}

func TestOneFailedReleaseDoesNotStopTheOthers(t *testing.T) {
	w := newWorld(t)
	w.activatorPod("192.0.2.20")
	for _, name := range []string{"a", "b"} {
		w.service(name, nil)
		w.policy(name, api.WakePolicySpec{Selector: map[string]string{"app": name}, Service: name})
	}
	w.pass()
	refuse := true
	w.cs.PrependReactor("patch", "services", func(a k8stesting.Action) (bool, runtime.Object, error) {
		return refuse && a.(k8stesting.PatchAction).GetName() == "a", nil, errors.New("no")
	})
	w.dropPolicy("a")
	w.dropPolicy("b")
	w.pass()
	w.untouched("b")
	if w.slice("a-activator") == nil {
		t.Error("service a leads nowhere now")
	}
	refuse = false
	w.pass()
	w.untouched("a")
}

func TestReleaseWithoutTheOldSelector(t *testing.T) {
	w := newWorld(t)
	w.activatorPod("192.0.2.20")
	w.service("encoder", nil)
	w.encoderService()
	w.pass()
	s := w.getService("encoder")
	s.Annotations[annoSelector] = "{broken"
	_, err := w.cs.CoreV1().Services("video").Update(ctx, s, metav1.UpdateOptions{})
	check(t, err)
	w.dropPolicy("encoder")
	w.pass()
	w.untouched("encoder")
}

func TestServiceWithoutASelector(t *testing.T) {
	t.Run("endpoints made by hand stay", func(t *testing.T) {
		w := newWorld(t)
		w.activatorPod("192.0.2.20")
		w.service("encoder", func(s *corev1.Service) { s.Spec.Selector = nil })
		check(t, w.cs.Tracker().Add(&discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{Name: "by-hand", Namespace: "video",
			Labels: map[string]string{discoveryv1.LabelServiceName: "encoder"}}}))
		w.encoderService()
		w.pass()
		if w.slice("by-hand") == nil || w.slice("encoder-activator") != nil {
			t.Error("the service was taken over")
		}
	})
	t.Run("left out of the manifest on purpose", func(t *testing.T) {
		w := newWorld(t)
		w.activatorPod("192.0.2.20")
		w.service("encoder", func(s *corev1.Service) { s.Spec.Selector = nil })
		w.encoderService()
		w.pass()
		if w.slice("encoder-activator") == nil {
			t.Error("the service doesn't lead to the activator")
		}
		w.dropPolicy("encoder")
		w.pass()
		w.untouched("encoder") // it gets the policy's selector
	})
}

// An object that can't be read must not stop the others, nor put its own machine to sleep.
func TestUnreadableTimes(t *testing.T) {
	w := newWorld(t)
	w.encoderService()
	odd := func(kind, name string, spec map[string]any) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{"apiVersion": api.Group + "/" + api.Version, "kind": kind,
			"metadata": map[string]any{"name": name, "creationTimestamp": w.now.UTC().Format(time.RFC3339)}, "spec": spec}}
	}
	p := odd("WakePolicy", "odd", map[string]any{"selector": map[string]any{"app": "x"}, "quietTime": "9999999999h"})
	p.SetNamespace("video")
	_, err := w.policies().Create(ctx, p, metav1.CreateOptions{})
	check(t, err)
	_, err = w.dyn.Resource(api.WakeRequests).Create(ctx, odd("WakeRequest", "odd", map[string]any{"node": "gpu",
		"because": map[string]any{"manual": "x"}, "until": "2000-01-01T00:00:00+99:00"}), metav1.CreateOptions{})
	check(t, err)
	w.run(5 * time.Minute)
	w.want(Awake, "the odd request keeps it awake")
	check(t, w.dyn.Resource(api.WakeRequests).Delete(ctx, "odd", metav1.DeleteOptions{}))
	w.run(2 * time.Minute)
	w.want(Snoozing, "the odd policy doesn't stop anything")
}

// Without its label, a machine is still brought back from a sleep that has begun.
func TestLabelRemovedWhileAsleep(t *testing.T) {
	w := newWorld(t)
	w.sleep()
	w.patchNode(`{"metadata":{"labels":{"snooze/enabled":null}}}`)
	w.silent = false
	w.run(5 * time.Minute)
	n := w.node()
	if stateOf(n) != Awake || n.Spec.Unschedulable || halfway(n) {
		t.Errorf("state %s, cordoned %v, annotations %v", stateOf(n), n.Spec.Unschedulable, n.Annotations)
	}
	w.run(10 * time.Minute)
	w.want(Awake, "it is no longer managed")
}

func TestOldSnoozePodDoesNotStopAWake(t *testing.T) {
	w := newWorld(t)
	w.sleep()
	now := metav1.NewTime(w.now)
	check(t, w.cs.Tracker().Add(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "old", Namespace: "snooze-system", DeletionTimestamp: &now,
		Finalizers: []string{"x"}, Labels: map[string]string{"app.kubernetes.io/name": "snooze-controller"}}, Spec: corev1.PodSpec{NodeName: "gpu"}}))
	w.request("m", api.Because{Manual: "x"}, time.Time{})
	w.run(5 * time.Second)
	w.want(Waking, "a request names it")
}

func TestEvictedPodDoesNotKeepTraffic(t *testing.T) {
	w := newWorld(t)
	w.encoderService()
	p, err := w.cs.CoreV1().Pods("video").Get(ctx, "encoder", metav1.GetOptions{})
	check(t, err)
	live := p.DeepCopy()
	live.Name, live.Spec.NodeName = "encoder-2", "always-on"
	check(t, w.cs.Tracker().Add(live))
	p.Status.Phase = corev1.PodFailed
	_, err = w.cs.CoreV1().Pods("video").Update(ctx, p, metav1.UpdateOptions{})
	check(t, err)
	w.request("", traffic, time.Time{})
	w.pass()
	if len(w.requests()) != 0 {
		t.Error("an evicted pod counts as the service")
	}
}
