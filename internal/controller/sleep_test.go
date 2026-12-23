package controller

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"snooze/controller/internal/api"
)

func (w *world) blocked() bool { return w.node().Annotations[api.AnnoBlocked] != "" }

func (w *world) policy(name string, s api.WakePolicySpec) {
	w.t.Helper()
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&api.WakePolicy{
		TypeMeta:   metav1.TypeMeta{APIVersion: api.Group + "/" + api.Version, Kind: "WakePolicy"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "video"}, Spec: s})
	check(w.t, err)
	_, err = w.dyn.Resource(api.WakePolicies).Namespace("video").Create(ctx, &unstructured.Unstructured{Object: m}, metav1.CreateOptions{})
	check(w.t, err)
}

// encoder adds a pod with a busy probe.
func (w *world) encoder() *corev1.Pod {
	w.t.Helper()
	p, err := w.cs.CoreV1().Pods("video").Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "encoder", Namespace: "video", Labels: map[string]string{"app": "encoder"}},
		Spec:       corev1.PodSpec{NodeName: "gpu"},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "192.0.2.9",
			ContainerStatuses: []corev1.ContainerStatus{{State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}},
	}, metav1.CreateOptions{})
	check(w.t, err)
	w.policy("encoder", api.WakePolicySpec{Selector: map[string]string{"app": "encoder"},
		BusyProbe: &api.BusyProbe{Path: "/busy", Port: 8080, Interval: metav1.Duration{Duration: 30 * time.Second}}})
	return p
}

func (w *world) say(busy bool, problem string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.busy, w.problem = busy, problem
}

func TestBusyPodKeepsItsMachineAwake(t *testing.T) {
	w := newWorld(t)
	w.encoder()
	w.say(true, "")
	w.run(3 * time.Hour)
	w.want(Awake, "the pod is busy")
	if r := w.requests(); len(r) != 1 || r[0].Spec.Because != (api.Because{Pod: "video/encoder"}) {
		t.Fatalf("requests: %+v", r)
	}
	w.restart() // nobody has asked it yet
	w.pass()
	if len(w.requests()) != 1 {
		t.Fatal("the request was dropped before the pod answered")
	}
	w.say(false, "")
	w.run(35 * time.Second)
	if len(w.requests()) != 0 {
		t.Fatal("the pod is idle, but its request is still there")
	}
	w.run(time.Minute + 10*time.Second)
	w.want(Snoozing, "the pod is idle")

	// It is never asked while the machine sleeps, and the answer never wakes it.
	w.silent = true
	w.run(time.Minute)
	asks := w.asks
	w.say(true, "")
	w.run(time.Hour)
	w.want(Snoozing, "a probe never wakes a machine")
	if w.asks != asks {
		t.Error("a sleeping pod was asked")
	}
}

// A broken or stuck probe counts as busy, with a warning. A pod that isn't running has nothing to protect.
func TestStuckProbe(t *testing.T) {
	w := newWorld(t)
	p := w.encoder()
	w.say(false, "gave no answer within 5s")
	w.run(3 * time.Hour)
	w.want(Awake, "nobody knows whether it is busy")
	if n := w.events("BusyProbeFailed"); n < 2 || n > 4 {
		t.Errorf("%d warnings in three hours, want one an hour", n)
	}
	p.Status.ContainerStatuses[0].State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{}}
	_, err := w.cs.CoreV1().Pods("video").UpdateStatus(ctx, p, metav1.UpdateOptions{})
	check(t, err)
	w.run(5 * time.Second)
	if len(w.requests()) != 0 {
		t.Error("a pod that isn't running still has a request")
	}
}

// The safe order: wait, block, ask again, suspend.
func TestSleepOrder(t *testing.T) {
	w := newWorld(t)
	w.encoder()
	for !w.blocked() {
		w.run(5 * time.Second)
	}
	w.want(Awake, "blocked, but not asleep")
	if !w.node().Spec.Unschedulable || w.suspendJob() != nil {
		t.Error("blocked means: no new pods, and nothing else yet")
	}
	asks := w.asks
	w.now = w.now.Add(time.Second) // too early
	w.pass()
	w.want(Awake, "the block has to settle first")
	w.now = w.now.Add(2 * time.Second)
	w.pass()
	w.want(Snoozing, "nothing turned up")
	if w.asks <= asks {
		t.Error("the pod was not asked again")
	}
}

// Work that turns up at the last second undoes the block.
func TestLastSecondArrivals(t *testing.T) {
	for _, c := range []struct {
		name string
		mod  func(*world)
	}{
		{"a request", func(w *world) { w.request("m", maintenance, time.Time{}) }},
		{"a job that names it", func(w *world) { w.job("train", "gpu") }},
		{"a job's pod that was already on its way", func(w *world) {
			w.job("backup", "")
			w.jobPod("apps", "backup", corev1.PodPending)
		}},
		{"the pod became busy", func(w *world) { w.say(true, "") }},
		{"the probe broke", func(w *world) { w.say(false, "could not be reached") }},
		{"the relay died", func(w *world) { w.alone = true; w.now = w.now.Add(time.Minute) }},
		{"a request while the pod is being asked", func(w *world) {
			w.onAsk = func() {
				w.onAsk = nil
				w.request("late", maintenance, time.Time{})
			}
		}},
		{"the controller restarts, then a request", func(w *world) { w.restart(); w.request("m", maintenance, time.Time{}) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newWorld(t)
			w.encoder()
			for !w.blocked() {
				w.run(5 * time.Second)
			}
			c.mod(w)
			w.run(5 * time.Second)
			w.want(Awake, c.name)
			if w.suspendJob() != nil {
				t.Fatal("the machine was suspended")
			}
			w.run(5 * time.Second)
			if w.blocked() || w.node().Spec.Unschedulable {
				t.Error("the block was not undone")
			}
		})
	}
}

func TestRestartWhileBlocked(t *testing.T) {
	w := newWorld(t)
	w.encoder()
	for !w.blocked() {
		w.run(5 * time.Second)
	}
	w.restart()
	w.run(5 * time.Second)
	w.want(Snoozing, "the new controller asked everything again")
}

// A node that a person cordoned stays cordoned.
func TestKeepsAForeignCordon(t *testing.T) {
	for _, how := range []string{"slept", "undone", "powered off"} {
		t.Run(how, func(t *testing.T) {
			w := newWorld(t)
			w.patchNode(`{"spec":{"unschedulable":true}}`)
			switch how {
			case "slept":
				w.sleep()
			case "undone":
				for !w.blocked() {
					w.run(5 * time.Second)
				}
			case "powered off":
				w.silent = true
				w.run(2 * time.Minute)
				w.want(Snoozing, "silent")
			}
			w.request("m", maintenance, time.Time{})
			w.run(5 * time.Second)
			w.silent = false
			w.run(10 * time.Second)
			w.want(Awake, "requested")
			if n := w.node(); !n.Spec.Unschedulable || w.blocked() || n.Annotations[annoKeepCordon] != "" {
				t.Errorf("cordon %v, annotations %v", n.Spec.Unschedulable, n.Annotations)
			}
		})
	}
}

func TestAskBusy(t *testing.T) {
	t.Parallel()
	elsewhere := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) }))
	defer elsewhere.Close()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/busy":
			w.WriteHeader(200)
		case "/idle":
			w.WriteHeader(204)
		case "/moved":
			http.Redirect(w, r, elsewhere.URL, http.StatusFound)
		default:
			w.WriteHeader(500)
		}
	}))
	for path, want := range map[string]struct {
		busy bool
		msg  string
	}{"/busy": {true, ""}, "/idle": {false, ""}, "/moved": {true, "answered 302"}, "/x": {true, "answered 500"}} {
		if busy, msg := askBusy(ctx, s.URL+path); busy != want.busy || !strings.HasPrefix(msg, want.msg) || (msg == "") != (want.msg == "") {
			t.Errorf("%s: got %v, %q", path, busy, msg)
		}
	}
	s.Close()
	if busy, msg := askBusy(ctx, s.URL); !busy || msg != "could not be reached" {
		t.Errorf("no answer: got %v, %q", busy, msg)
	}
}
