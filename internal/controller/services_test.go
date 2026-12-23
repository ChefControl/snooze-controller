package controller

import (
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"snooze/controller/internal/api"
)

func (w *world) service(name string, mod func(*corev1.Service)) *corev1.Service {
	w.t.Helper()
	s := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "video"}, Spec: corev1.ServiceSpec{ClusterIP: "192.0.2.10",
		Selector: map[string]string{"app": name}, Ports: []corev1.ServicePort{{Name: "http", Port: 80, Protocol: corev1.ProtocolTCP}}}}
	if mod != nil {
		mod(s)
	}
	s, err := w.cs.CoreV1().Services("video").Create(ctx, s, metav1.CreateOptions{})
	check(w.t, err)
	return s
}

func (w *world) getService(name string) *corev1.Service {
	w.t.Helper()
	s, err := w.cs.CoreV1().Services("video").Get(ctx, name, metav1.GetOptions{})
	check(w.t, err)
	return s
}

func (w *world) slice(name string) *discoveryv1.EndpointSlice {
	s, err := w.cs.DiscoveryV1().EndpointSlices("video").Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil
	}
	return s
}

func (w *world) activatorPod(ip string) {
	w.t.Helper()
	w.cs.CoreV1().Pods("snooze-system").Delete(ctx, "activator", metav1.DeleteOptions{})
	_, err := w.cs.CoreV1().Pods("snooze-system").Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "activator", Labels: map[string]string{"app.kubernetes.io/name": "snooze-activator"}},
		Spec:       corev1.PodSpec{NodeName: "always-on"},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: ip,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}}, metav1.CreateOptions{})
	check(w.t, err)
}

func TestServiceLeadsToTheActivator(t *testing.T) {
	w := newWorld(t)
	w.service("encoder", nil)
	w.service("other", nil)
	// What Kubernetes itself has made for the service.
	direct := &discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{Name: "encoder-abc", Namespace: "video",
		Labels: map[string]string{discoveryv1.LabelServiceName: "encoder", api.LabelManagedBy: "endpointslice-controller.k8s.io"}}}
	check(t, w.cs.Tracker().Add(direct))
	w.encoderService()

	w.pass()
	if s := w.getService("encoder"); len(s.Spec.Selector) == 0 || w.slice("encoder-abc") == nil {
		t.Fatal("the service was taken away from its pods while there is no activator")
	}
	w.activatorPod("192.0.2.20")
	w.pass()
	s, in, slice := w.getService("encoder"), w.getService("encoder-snooze"), w.slice("encoder-activator")
	if len(s.Spec.Selector) != 0 || w.slice("encoder-abc") != nil {
		t.Error("the service still leads to its pods")
	}
	if in.Spec.Selector["app"] != "encoder" || in.Spec.Ports[0].Port != 80 {
		t.Errorf("internal service: %+v", in.Spec)
	}
	if slice == nil || slice.Endpoints[0].Addresses[0] != "192.0.2.20" || *slice.Ports[0].Name != "http" {
		t.Fatalf("slice: %+v", slice)
	}
	port := *slice.Ports[0].Port

	// A restarted activator has another address, and the port stays the same.
	w.activatorPod("192.0.2.21")
	w.restart()
	w.pass()
	if slice = w.slice("encoder-activator"); slice.Endpoints[0].Addresses[0] != "192.0.2.21" || *slice.Ports[0].Port != port {
		t.Errorf("slice after a restart: %+v", slice)
	}
	// Someone applies the original manifest again.
	s = w.getService("encoder")
	s.Spec.Selector = map[string]string{"app": "encoder", "tier": "gpu"}
	_, err := w.cs.CoreV1().Services("video").Update(ctx, s, metav1.UpdateOptions{})
	check(t, err)
	w.pass()
	if len(w.getService("encoder").Spec.Selector) != 0 {
		t.Error("the selector came back")
	}
	if o := w.getService("other"); len(o.Spec.Selector) == 0 || o.Labels[labelManaged] != "" {
		t.Error("a service without a policy was touched")
	}

	// Without the policy, everything is as before.
	check(t, w.dyn.Resource(api.WakePolicies).Namespace("video").Delete(ctx, "encoder", metav1.DeleteOptions{}))
	w.pass()
	s = w.getService("encoder")
	if s.Spec.Selector["tier"] != "gpu" || s.Labels[labelManaged] != "" || s.Annotations[annoSelector] != "" || w.slice("encoder-activator") != nil {
		t.Errorf("not given back: %+v %+v", s.ObjectMeta, s.Spec)
	}
	if _, err := w.cs.CoreV1().Services("video").Get(ctx, "encoder-snooze", metav1.GetOptions{}); err == nil {
		t.Error("the internal service was left behind")
	}
}

func TestServicesThatCannotBeManaged(t *testing.T) {
	for name, c := range map[string]struct {
		mod  func(*corev1.Service)
		want string
	}{
		"headless": {func(s *corev1.Service) { s.Spec.ClusterIP = corev1.ClusterIPNone }, "has no cluster IP"},
		"udp":      {func(s *corev1.Service) { s.Spec.Ports[0].Protocol = corev1.ProtocolUDP }, "only TCP"},
		"mixed": {func(s *corev1.Service) {
			s.Spec.Ports = append(s.Spec.Ports, corev1.ServicePort{Name: "dns", Port: 53, Protocol: corev1.ProtocolUDP})
		}, "only TCP"},
		"missing": {nil, "there is no service"},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			w.activatorPod("192.0.2.20")
			if c.mod != nil {
				w.service("encoder", c.mod)
			}
			w.encoderService()
			w.run(10 * w.c.cfg.Tick)
			if c.mod != nil && (len(w.getService("encoder").Spec.Selector) == 0 || w.slice("encoder-activator") != nil) {
				t.Error("it was changed all the same")
			}
			if n := w.events("PolicyProblem"); n != 0 {
				t.Errorf("%d events in the wrong namespace", n)
			}
			l, err := w.cs.CoreV1().Events("video").List(ctx, metav1.ListOptions{})
			check(t, err)
			if len(l.Items) != 1 || !strings.Contains(l.Items[0].Message, c.want) {
				t.Errorf("%d warnings: %+v", len(l.Items), l.Items)
			}
			check(t, w.dyn.Resource(api.WakePolicies).Namespace("video").Delete(ctx, "encoder", metav1.DeleteOptions{}))
			w.pass()
			if len(w.c.policyProblems) != 0 {
				t.Error("the problem outlived its policy")
			}
		})
	}
}

func TestPortsAreNeverShared(t *testing.T) {
	w := newWorld(t)
	w.activatorPod("192.0.2.20")
	seen := map[int32]string{}
	for _, name := range []string{"a", "b", "c"} {
		w.service(name, func(s *corev1.Service) {
			s.Spec.Ports = append(s.Spec.Ports, corev1.ServicePort{Name: "admin", Port: 81, Protocol: corev1.ProtocolTCP})
		})
		w.policy(name, api.WakePolicySpec{Selector: map[string]string{"app": name}, Service: name})
		w.pass()
	}
	for _, name := range []string{"a", "b", "c"} {
		for _, p := range w.slice(name + "-activator").Ports {
			if other := seen[*p.Port]; other != "" {
				t.Errorf("port %d belongs to %s and %s", *p.Port, other, name)
			}
			seen[*p.Port] = name
		}
	}
	if len(seen) != 6 {
		t.Errorf("%d ports, want 6", len(seen))
	}
}

// A problem with one service must not stop the others.
func TestOneBadServiceDoesNotStopTheOthers(t *testing.T) {
	w := newWorld(t)
	w.activatorPod("192.0.2.20")
	for _, name := range []string{"a", "b"} {
		w.service(name, nil)
		w.policy(name, api.WakePolicySpec{Selector: map[string]string{"app": name}, Service: name})
	}
	w.service("a-snooze", nil) // somebody else's
	w.pass()
	if len(w.getService("a").Spec.Selector) == 0 || len(w.getService("a-snooze").Spec.Selector) == 0 {
		t.Error("a service was taken over although its internal name is in use")
	}
	if len(w.getService("b").Spec.Selector) != 0 {
		t.Error("the other service was not taken over")
	}
}

func TestTheMachineThatRunsSnoozeNeverSleeps(t *testing.T) {
	w := newWorld(t)
	w.activatorPod("192.0.2.20")
	p, err := w.cs.CoreV1().Pods("snooze-system").Get(ctx, "activator", metav1.GetOptions{})
	check(t, err)
	p.Spec.NodeName = "gpu"
	_, err = w.cs.CoreV1().Pods("snooze-system").Update(ctx, p, metav1.UpdateOptions{})
	check(t, err)
	w.run(10 * time.Minute)
	w.want(Awake, "the activator runs on it")
	if w.events("RunsSnooze") == 0 {
		t.Error("no warning")
	}
}
