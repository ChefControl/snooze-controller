package activator

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"

	"snooze/controller/internal/api"
)

var ctx = context.Background()

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// world is a cluster with one machine, "gpu", and the service video/encoder on it. The test plays the
// controller and Kubernetes.
type world struct {
	t       *testing.T
	cs      *fake.Clientset
	dyn     *dynamicfake.FakeDynamicClient
	a       *Activator
	front   string // where callers connect
	hold    time.Duration
	stop    func()
	port    int32
	appPort int32
}

type option func(w *world, pod *corev1.Pod, p *api.WakePolicySpec, port *discoveryv1.EndpointPort)

// newWorld runs app as the pod's server and starts an activator in front of it. The machine sleeps.
func newWorld(t *testing.T, app net.Listener, opts ...option) *world {
	t.Helper()
	t.Parallel()
	w := &world{t: t, hold: 10 * time.Second, appPort: int32(app.Addr().(*net.TCPAddr).Port), port: freePort(t)}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "encoder-1", Namespace: "video", UID: "pod-1", Labels: map[string]string{"app": "encoder"}},
		Spec:   corev1.PodSpec{NodeName: "gpu", Containers: []corev1.Container{{Name: "encoder"}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "127.0.0.1"}}
	spec := api.WakePolicySpec{Selector: map[string]string{"app": "encoder"}, Service: "encoder", QuietTime: metav1.Duration{Duration: 20 * time.Minute}}
	name, yes := "main", true
	port := discoveryv1.EndpointPort{Name: &name, Port: &w.port}
	for _, o := range opts {
		o(w, pod, &spec, &port)
	}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu", Labels: map[string]string{api.LabelState: api.StateSnoozing}}}
	node.Status.NodeInfo.BootID = "boot-1"
	w.cs = fake.NewClientset(node, pod,
		&discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{Name: "encoder-activator", Namespace: "video",
			Labels: map[string]string{discoveryv1.LabelServiceName: "encoder", api.LabelManagedBy: api.ManagedBy}},
			Ports: []discoveryv1.EndpointPort{port}},
		&discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{Name: "encoder-snooze-x", Namespace: "video",
			Labels: map[string]string{discoveryv1.LabelServiceName: "encoder-snooze"}},
			Endpoints: []discoveryv1.Endpoint{{Addresses: []string{"127.0.0.1"}, Conditions: discoveryv1.EndpointConditions{Ready: &yes},
				TargetRef: &corev1.ObjectReference{Kind: "Pod", Name: pod.Name, UID: pod.UID}}},
			Ports: []discoveryv1.EndpointPort{{Name: &name, Port: &w.appPort}}})
	w.dyn = dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		api.WakeRequests: "WakeRequestList", api.WakePolicies: "WakePolicyList"})
	policy := &api.WakePolicy{TypeMeta: metav1.TypeMeta{APIVersion: api.Group + "/" + api.Version, Kind: "WakePolicy"},
		ObjectMeta: metav1.ObjectMeta{Name: "encoder", Namespace: "video"}, Spec: spec}
	u, err := runtime.DefaultUnstructuredConverter.ToUnstructured(policy)
	check(t, err)
	_, err = w.dyn.Resource(api.WakePolicies).Namespace("video").Create(ctx, &unstructured.Unstructured{Object: u}, metav1.CreateOptions{})
	check(t, err)
	w.front = fmt.Sprintf("127.0.0.1:%d", w.port)
	w.start()
	return w
}

func (w *world) start() {
	w.t.Helper()
	w.a = New(Config{Namespace: "snooze-system", Name: "activator", Bind: "127.0.0.1", Hold: w.hold, ReportEvery: 30 * time.Millisecond,
		Check: 20 * time.Millisecond, Sniff: 300 * time.Millisecond}, w.cs, w.dyn)
	c, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); w.a.Run(c) }()
	w.stop = sync.OnceFunc(func() { cancel(); <-done })
	w.t.Cleanup(w.stop)
	eventually(w.t, "the activator is ready", w.a.ready.Load)
}

func (w *world) setNode(mod func(*corev1.Node)) {
	w.t.Helper()
	n, err := w.cs.CoreV1().Nodes().Get(ctx, "gpu", metav1.GetOptions{})
	check(w.t, err)
	n = n.DeepCopy()
	mod(n)
	_, err = w.cs.CoreV1().Nodes().Update(ctx, n, metav1.UpdateOptions{})
	check(w.t, err)
}

func (w *world) wake() {
	w.t.Helper()
	w.setNode(func(n *corev1.Node) {
		n.Labels[api.LabelState] = api.StateAwake
		n.Annotations = map[string]string{api.AnnoSince: time.Now().Format(time.RFC3339Nano)}
	})
}

func (w *world) sleep() {
	w.t.Helper()
	w.setNode(func(n *corev1.Node) { n.Labels[api.LabelState] = api.StateSnoozing })
}

func (w *world) requests() []api.WakeRequest {
	w.t.Helper()
	l, err := w.a.api.ListRequests(ctx)
	check(w.t, err)
	return l
}

func (w *world) deleteRequests() {
	w.t.Helper()
	for _, r := range w.requests() {
		check(w.t, w.dyn.Resource(api.WakeRequests).Delete(ctx, r.Name, metav1.DeleteOptions{}))
	}
}

// heard is the time in the activator's last report.
func (w *world) heard() time.Time {
	l, err := w.cs.CoordinationV1().Leases("snooze-system").Get(ctx, api.ActivatorLease, metav1.GetOptions{})
	if err != nil {
		return time.Time{}
	}
	return l.Spec.RenewTime.Time
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("timed out: %s", what)
}

func freePort(t *testing.T) int32 {
	t.Helper()
	l := listenLocal(t)
	defer l.Close()
	return int32(l.Addr().(*net.TCPAddr).Port)
}

func listenLocal(t *testing.T) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	return l
}

// webApp serves h over HTTP/1 and unencrypted HTTP/2.
func webApp(t *testing.T, h http.HandlerFunc) net.Listener {
	t.Helper()
	var p http.Protocols
	p.SetHTTP1(true)
	p.SetUnencryptedHTTP2(true)
	l := listenLocal(t)
	s := &http.Server{Handler: h, Protocols: &p}
	go s.Serve(l)
	t.Cleanup(func() { s.Close() })
	return l
}

// rawApp answers every line with "echo <line>", after a greeting if there is one.
func rawApp(t *testing.T, greeting string) net.Listener {
	t.Helper()
	l := listenLocal(t)
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				io.WriteString(c, greeting)
				for s := bufio.NewScanner(c); s.Scan(); {
					fmt.Fprintf(c, "echo %s\n", s.Text())
				}
			}()
		}
	}()
	return l
}

func named(name string) option {
	return func(_ *world, _ *corev1.Pod, _ *api.WakePolicySpec, p *discoveryv1.EndpointPort) {
		p.AppProtocol = &name
	}
}

func readiness(p *corev1.Probe) option {
	return func(_ *world, pod *corev1.Pod, _ *api.WakePolicySpec, _ *discoveryv1.EndpointPort) {
		pod.Spec.Containers[0].ReadinessProbe = p
	}
}

func holdFor(d time.Duration) option {
	return func(w *world, _ *corev1.Pod, _ *api.WakePolicySpec, _ *discoveryv1.EndpointPort) { w.hold = d }
}

type answer struct {
	code int
	body string
	err  error
}

func get(client *http.Client, url string) answer {
	resp, err := client.Get(url)
	if err != nil {
		return answer{err: err}
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return answer{resp.StatusCode, strings.TrimSpace(string(b)), err}
}

func TestHoldsARequestUntilTheMachineIsAwake(t *testing.T) {
	var ready atomic.Bool
	var early atomic.Int32
	app := webApp(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/ready" {
			if !ready.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
			return
		}
		if !ready.Load() {
			early.Add(1)
		}
		fmt.Fprintf(w, "%s %s %s", r.Method, r.Host, r.URL.RequestURI())
	})
	w := newWorld(t, app, readiness(&corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/ready", Port: intstr.FromInt32(int32(app.Addr().(*net.TCPAddr).Port))}}}))

	got := make(chan answer, 20)
	for range cap(got) {
		go func() { got <- get(http.DefaultClient, "http://"+w.front+"/upload?a=1;b=2") }()
	}
	eventually(t, "there is a wake request", func() bool { return len(w.requests()) == 1 })
	r := w.requests()[0]
	if r.Spec.Node != "gpu" || r.Spec.Because.Service != "video/encoder" {
		t.Errorf("request: %+v", r.Spec)
	}
	select {
	case a := <-got:
		t.Fatalf("answered while the machine sleeps: %+v", a)
	case <-time.After(150 * time.Millisecond):
	}
	w.wake()
	select {
	case a := <-got:
		t.Fatalf("answered before the pod was ready: %+v", a)
	case <-time.After(150 * time.Millisecond):
	}
	ready.Store(true)
	for range cap(got) {
		if a := <-got; a.err != nil || a.code != 200 || a.body != "GET "+w.front+" /upload?a=1;b=2" {
			t.Errorf("answer: %+v", a)
		}
	}
	if early.Load() > 0 || len(w.requests()) != 1 {
		t.Errorf("%d early requests, %d wake requests", early.Load(), len(w.requests()))
	}
}

func TestAMachineAboutToSleepTakesNothing(t *testing.T) {
	w := newWorld(t, webApp(t, func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok") }))
	w.wake()
	w.setNode(func(n *corev1.Node) { n.Annotations[api.AnnoBlocked] = time.Now().Format(time.RFC3339Nano) })
	got := make(chan answer, 1)
	go func() { got <- get(http.DefaultClient, "http://"+w.front+"/") }()
	eventually(t, "the controller can see that it is needed", func() bool { return len(w.requests()) == 1 })
	select {
	case a := <-got:
		t.Fatalf("answered by a machine that is about to sleep: %+v", a)
	case <-time.After(100 * time.Millisecond):
	}
	w.setNode(func(n *corev1.Node) { delete(n.Annotations, api.AnnoBlocked) })
	if a := <-got; a.body != "ok" {
		t.Errorf("%+v", a)
	}
}

func TestGivesUpWhenTheMachineDoesNotWake(t *testing.T) {
	w := newWorld(t, rawApp(t, ""), holdFor(300*time.Millisecond))
	if a := get(http.DefaultClient, "http://"+w.front+"/"); a.code != http.StatusServiceUnavailable {
		t.Errorf("web: %+v", a)
	}
	c, err := net.Dial("tcp", w.front)
	check(t, err)
	c.SetDeadline(time.Now().Add(5 * time.Second))
	if b, err := io.ReadAll(c); err != nil || len(b) > 0 {
		t.Errorf("raw: %q %v", b, err)
	}
	// The controller drops the request after a failed wake. The next caller makes a new one at once.
	w.deleteRequests()
	time.Sleep(100 * time.Millisecond)
	if n := len(w.requests()); n != 0 {
		t.Fatalf("%d wake requests although nobody waits", n)
	}
	go get(http.DefaultClient, "http://"+w.front+"/")
	eventually(t, "a new wake request", func() bool { return len(w.requests()) == 1 })
}

// If its wake request is deleted under a held connection, there has to be a new one.
func TestLostRequestIsMadeAgain(t *testing.T) {
	w := newWorld(t, webApp(t, func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok") }))
	got := make(chan answer, 1)
	go func() { got <- get(http.DefaultClient, "http://"+w.front+"/") }()
	for range 3 {
		eventually(t, "a wake request", func() bool { return len(w.requests()) == 1 })
		w.deleteRequests()
	}
	eventually(t, "another one", func() bool { return len(w.requests()) == 1 })
	w.wake()
	if a := <-got; a.body != "ok" {
		t.Errorf("%+v", a)
	}
}

func TestRequestInFlightCountsAsUse(t *testing.T) {
	release := make(chan struct{})
	w := newWorld(t, webApp(t, func(w http.ResponseWriter, _ *http.Request) { <-release; io.WriteString(w, "done") }))
	w.wake()
	got := make(chan answer, 1)
	go func() { got <- get(http.DefaultClient, "http://"+w.front+"/") }()
	eventually(t, "a wake request", func() bool { return len(w.requests()) == 1 })
	first := w.requests()[0].ActiveAt()
	eventually(t, "a silent request still counts", func() bool { return w.requests()[0].ActiveAt().Sub(first) >= 2*time.Second })
	close(release)
	if a := <-got; a.body != "done" {
		t.Fatalf("%+v", a)
	}
	// Now the connection is idle. The reports go on, and the last use stays where it is.
	time.Sleep(1100 * time.Millisecond)
	last := w.requests()[0].ActiveAt()
	time.Sleep(1500 * time.Millisecond)
	if again := w.requests()[0].ActiveAt(); !again.Equal(last) || w.heard().Sub(last) < time.Second {
		t.Errorf("last use %s, then %s; reported at %s", last, again, w.heard())
	}
}

func TestRestartAdoptsItsRequests(t *testing.T) {
	w := newWorld(t, rawApp(t, ""))
	old := api.NewRequest("gpu", api.Because{Service: "video/encoder"})
	w.stop()
	old.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Hour))
	_, err := w.a.api.CreateRequest(ctx, old)
	check(t, err)
	w.start()
	eventually(t, "the service counts as used now", func() bool {
		l := w.requests()[0].Status.LastActive
		return l != nil && time.Since(l.Time) < 5*time.Second
	})
}

// One service that can't be written must not make the others look quiet, nor hold back their reports
// when it simply has no machine.
func TestNoReportWithoutTheUses(t *testing.T) {
	w := newWorld(t, webApp(t, func(http.ResponseWriter, *http.Request) {}))
	eventually(t, "a report", func() bool { return !w.heard().IsZero() })
	check(t, w.cs.CoreV1().Pods("video").Delete(ctx, "encoder-1", metav1.DeleteOptions{}))
	go get(http.DefaultClient, "http://"+w.front+"/")
	eventually(t, "the caller waits", func() bool {
		s := w.a.service("video/encoder")
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.waiting == 1
	})
	before := w.heard()
	eventually(t, "reports go on without a machine", func() bool { return w.heard().After(before.Add(100 * time.Millisecond)) })
}

func TestIgnoredPaths(t *testing.T) {
	w := newWorld(t, webApp(t, func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "models") }),
		func(_ *world, _ *corev1.Pod, p *api.WakePolicySpec, _ *discoveryv1.EndpointPort) {
			p.IgnorePaths = []string{"/v1/models"}
		})
	for _, path := range []string{"/v1/models", "/v1/models/one"} {
		if a := get(http.DefaultClient, "http://"+w.front+path); a.code != http.StatusServiceUnavailable || a.body != "asleep" {
			t.Errorf("%s while asleep: %+v", path, a)
		}
	}
	w.wake()
	eventually(t, "an answer once it is awake", func() bool {
		return get(http.DefaultClient, "http://"+w.front+"/v1/models").body == "models"
	})
	time.Sleep(100 * time.Millisecond)
	if len(w.requests()) != 0 {
		t.Error("an ignored path made a wake request")
	}
	if a := get(http.DefaultClient, "http://"+w.front+"/v1/modelsX"); a.body != "models" || len(w.requests()) != 1 {
		t.Errorf("another path is not ignored: %+v, %d wake requests", a, len(w.requests()))
	}
}

func TestHTTP2(t *testing.T) {
	w := newWorld(t, webApp(t, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, r.Proto) }))
	w.wake()
	var p http.Protocols
	p.SetUnencryptedHTTP2(true)
	c := &http.Client{Transport: &http.Transport{Protocols: &p}}
	if a := get(c, "http://"+w.front+"/"); a.body != "HTTP/2.0" {
		t.Errorf("%+v", a)
	}
}

func TestStreamedAnswerArrivesAsItIsSent(t *testing.T) {
	next := make(chan struct{})
	w := newWorld(t, webApp(t, func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, "one\n")
		w.(http.Flusher).Flush()
		<-next
		io.WriteString(w, "two\n")
	}))
	w.wake()
	resp, err := http.Get("http://" + w.front + "/")
	check(t, err)
	defer resp.Body.Close()
	r := bufio.NewReader(resp.Body)
	if s, _ := r.ReadString('\n'); s != "one\n" {
		t.Errorf("%q", s)
	}
	close(next)
	if s, _ := r.ReadString('\n'); s != "two\n" {
		t.Errorf("%q", s)
	}
}

func TestWhatTheAppLearnsAboutTheCaller(t *testing.T) {
	w := newWorld(t, webApp(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "%s|%s", r.Header["X-Forwarded-For"], r.Header.Get("X-Forwarded-Proto"))
	}))
	w.wake()
	r, _ := http.NewRequest("GET", "http://"+w.front, nil)
	r.Header.Set("X-Forwarded-For", "192.0.2.7")
	r.Header.Set("X-Forwarded-Proto", "https")
	resp, err := http.DefaultClient.Do(r)
	check(t, err)
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if string(b) != "[192.0.2.7, 127.0.0.1]|https" {
		t.Errorf("%s", b)
	}
}

// upgradeApp switches to a protocol that echoes lines, like a WebSocket server would.
func upgradeApp(t *testing.T) net.Listener {
	return webApp(t, func(w http.ResponseWriter, r *http.Request) {
		c, rw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer c.Close()
		io.WriteString(c, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: lines\r\n\r\n")
		for {
			s, err := rw.ReadString('\n')
			if err != nil {
				return
			}
			io.WriteString(c, "echo "+s)
		}
	})
}

type line struct {
	t *testing.T
	net.Conn
	r *bufio.Reader
}

func dialLine(t *testing.T, addr string) *line {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	check(t, err)
	t.Cleanup(func() { c.Close() })
	c.SetDeadline(time.Now().Add(15 * time.Second))
	return &line{t, c, bufio.NewReader(c)}
}

func (l *line) say(s string) { io.WriteString(l, s) }

func (l *line) hear(want string) {
	l.t.Helper()
	if s, err := l.r.ReadString('\n'); err != nil || s != want {
		l.t.Fatalf("heard %q, %v; want %q", s, err, want)
	}
}

func upgrade(t *testing.T, addr string) *line {
	t.Helper()
	l := dialLine(t, addr)
	l.say("GET / HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: lines\r\n\r\n")
	l.hear("HTTP/1.1 101 Switching Protocols\r\n")
	for {
		s, err := l.r.ReadString('\n')
		check(t, err)
		if s == "\r\n" {
			return l
		}
	}
}

// Whatever kind of long connection it is, it may stay open while the machine sleeps, and data on it
// wakes the machine and only then goes through.
func TestLongConnections(t *testing.T) {
	for name, open := range map[string]func(*testing.T) (*world, *line){
		"websocket": func(t *testing.T) (*world, *line) {
			w := newWorld(t, upgradeApp(t))
			w.wake()
			return w, upgrade(t, w.front)
		},
		"raw": func(t *testing.T) (*world, *line) {
			w := newWorld(t, rawApp(t, "hello\n")) // the server speaks first
			w.wake()
			l := dialLine(t, w.front)
			l.hear("hello\n")
			return w, l
		},
	} {
		t.Run(name, func(t *testing.T) {
			w, l := open(t)
			l.say("one\n")
			l.hear("echo one\n")
			s := w.a.service("video/encoder")
			s.mu.Lock()
			if s.inflight != 0 {
				t.Error("a long connection counts as a request that waits for its answer")
			}
			s.mu.Unlock()

			// Quiet for long enough, so its request ends and the machine sleeps.
			time.Sleep(1100 * time.Millisecond)
			w.deleteRequests()
			w.sleep()
			eventually(t, "the activator knows", func() bool {
				s.mu.Lock()
				defer s.mu.Unlock()
				n, _ := w.a.nodes.Get("gpu")
				return s.req == nil && stateOf(n) == api.StateSnoozing
			})
			time.Sleep(200 * time.Millisecond)
			if len(w.requests()) != 0 {
				t.Fatal("a silent connection made a wake request")
			}
			l.say("two\n")
			eventually(t, "the data wakes the machine", func() bool { return len(w.requests()) == 1 })
			l.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
			if s, err := l.r.ReadString('\n'); err == nil {
				t.Fatalf("heard %q from a sleeping machine", s)
			}
			l.SetReadDeadline(time.Now().Add(10 * time.Second))
			w.wake()
			l.hear("echo two\n")
		})
	}
}

func TestEndsConnectionsToAPodThatIsGone(t *testing.T) {
	for name, end := range map[string]func(*world){
		"pod deleted":       func(w *world) { w.cs.CoreV1().Pods("video").Delete(ctx, "encoder-1", metav1.DeleteOptions{}) },
		"machine restarted": func(w *world) { w.setNode(func(n *corev1.Node) { n.Status.NodeInfo.BootID = "boot-2" }) },
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, rawApp(t, "hello\n"))
			w.wake()
			l := dialLine(t, w.front)
			l.hear("hello\n")
			end(w)
			if _, err := l.r.ReadString('\n'); err == nil || errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("not closed: %v", err)
			}
			eventually(t, "nothing is left behind", func() bool {
				w.a.mu.Lock()
				defer w.a.mu.Unlock()
				return len(w.a.flows) == 0
			})
		})
	}
}

// A caller that is done sending still gets the rest of its answer.
func TestHalfClosedConnection(t *testing.T) {
	l := listenLocal(t)
	defer l.Close()
	go func() {
		c, err := l.Accept()
		for ; err == nil; c, err = l.Accept() {
			go func(c net.Conn) {
				b, _ := io.ReadAll(c)
				fmt.Fprintf(c, "%d bytes\n", len(b))
				c.Close()
			}(c)
		}
	}()
	w := newWorld(t, l)
	w.wake()
	c := dialLine(t, w.front)
	c.say(strings.Repeat("x", 1<<20))
	check(t, c.Conn.(*net.TCPConn).CloseWrite())
	c.hear("1048576 bytes\n")
}

func TestSniff(t *testing.T) {
	for name, c := range map[string]struct {
		kind  portKind
		send  string
		close bool
		web   bool
		fails bool
	}{
		"get":              {send: "GET / HTTP/1.1\r\n", web: true},
		"other method":     {send: "PROPFIND /x HTTP/1.1\r\n", web: true},
		"http2":            {send: "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n", web: true},
		"redis":            {send: "*1\r\n$4\r\nPING\r\n"},
		"looks like http":  {send: "GET key\r\n"},
		"tls":              {send: "\x16\x03\x01\x02\x00\x01"},
		"server first":     {},
		"part of a method": {send: "GE"},
		"silent web":       {kind: web, send: "GET /late HTTP/1.1\r\n", web: true},
		"never spoke":      {close: true, fails: true},
		"no newline":       {send: "PING", close: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ln := listenLocal(t)
			defer ln.Close()
			out, err := net.Dial("tcp", ln.Addr().String())
			check(t, err)
			defer out.Close()
			in, err := ln.Accept()
			check(t, err)
			defer in.Close()
			go func() {
				if c.kind == web {
					time.Sleep(300 * time.Millisecond)
				}
				io.WriteString(out, c.send)
				if c.close {
					out.Close()
				}
			}()
			p := &peeked{Conn: in, r: bufio.NewReaderSize(in, 16<<10)}
			l := &listener{kind: c.kind, svc: &service{a: &Activator{cfg: Config{Sniff: 100 * time.Millisecond}}}}
			isWeb, err := l.sniff(p)
			if isWeb != c.web || (err != nil) != c.fails {
				t.Fatalf("web=%v err=%v", isWeb, err)
			}
			if c.fails || c.send == "" {
				return
			}
			b := make([]byte, len(c.send)) // nothing that was looked at is lost
			if _, err := io.ReadFull(p, b); err != nil || string(b) != c.send {
				t.Errorf("read %q, %v", b, err)
			}
		})
	}
}

func TestKindOf(t *testing.T) {
	for _, c := range []struct {
		name, protocol string
		want           portKind
	}{
		{"http", "", web}, {"http-api", "", web}, {"grpc", "", web}, {"https", "", raw}, {"", "", unknown}, {"main", "", unknown},
		{"httpish", "", unknown}, {"main", "http", web}, {"main", "kubernetes.io/h2c", web}, {"main", "kubernetes.io/ws", web},
		{"http", "https", raw}, {"main", "postgresql", raw}, {"main", "kubernetes.io/wss", raw},
	} {
		p := discoveryv1.EndpointPort{Name: &c.name}
		if c.protocol != "" {
			p.AppProtocol = &c.protocol
		}
		if got := kindOf(p); got != c.want {
			t.Errorf("%q %q: %v, want %v", c.name, c.protocol, got, c.want)
		}
	}
}

func TestProbes(t *testing.T) {
	app := webApp(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			if r.Host != "my.host" || r.Header.Get("X-Key") != "1" {
				w.WriteHeader(400)
			}
		case "/redirect":
			http.Redirect(w, r, "/bad", http.StatusFound)
		case "/grpc.health.v1.Health/Check":
			b, _ := io.ReadAll(r.Body)
			status := byte(2)
			if string(b) == "\x00\x00\x00\x00\x07\x0a\x05model" {
				status = 1
			}
			w.Header().Set("Content-Type", "application/grpc")
			w.Write([]byte{0, 0, 0, 0, 2, 8, status})
		default:
			w.WriteHeader(500)
		}
	})
	port := int32(app.Addr().(*net.TCPAddr).Port)
	closed := intstr.FromInt32(freePort(t))
	now := time.Now()
	http := func(path string) *corev1.Probe {
		return &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: path, Port: intstr.FromString("api"),
			HTTPHeaders: []corev1.HTTPHeader{{Name: "Host", Value: "my.host"}, {Name: "X-Key", Value: "1"}}}}}
	}
	grpc := func(service string) *corev1.Probe {
		return &corev1.Probe{ProbeHandler: corev1.ProbeHandler{GRPC: &corev1.GRPCAction{Port: port, Service: &service}}}
	}
	tcp := func(p intstr.IntOrString) *corev1.Probe {
		return &corev1.Probe{ProbeHandler: corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: p}}}
	}
	exec := &corev1.Probe{ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{}}, PeriodSeconds: 10, FailureThreshold: 3, TimeoutSeconds: 1}
	for name, c := range map[string]struct {
		probe      *corev1.Probe
		awake      time.Time
		transition time.Time
		ok         bool
	}{
		"http":                   {probe: http("/ok"), ok: true},
		"redirect":               {probe: http("/redirect"), ok: true},
		"http error":             {probe: http("/bad")},
		"tcp":                    {probe: tcp(intstr.FromInt32(port)), ok: true},
		"tcp closed":             {probe: tcp(closed)},
		"unknown port":           {probe: tcp(intstr.FromString("nope"))},
		"grpc":                   {probe: grpc("model"), ok: true},
		"grpc not serving":       {probe: grpc("other")},
		"command, just awake":    {probe: exec, awake: now.Add(-5 * time.Second), transition: now.Add(-time.Hour)},
		"command, fresh result":  {probe: exec, awake: now.Add(-5 * time.Second), transition: now, ok: true},
		"command, had its time":  {probe: exec, awake: now.Add(-32 * time.Second), transition: now.Add(-time.Hour), ok: true},
		"no probe":               {ok: true},
		"nobody listens, at all": {probe: http("/ok")},
	} {
		t.Run(name, func(t *testing.T) {
			b := backend{ports: map[string]int32{"api": port}, pod: &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: types.UID(name)},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "sidecar"}, {Name: "app", ReadinessProbe: c.probe,
					Ports: []corev1.ContainerPort{{Name: "api", ContainerPort: port}}}}},
				Status: corev1.PodStatus{PodIP: "127.0.0.1", Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue,
					LastTransitionTime: metav1.NewTime(c.transition)}}}}}
			if strings.HasPrefix(name, "nobody") {
				b.pod.Spec.Containers[1].Ports[0].ContainerPort = closed.IntVal
			}
			if err := probePod(ctx, b, "api", c.awake); (err == nil) != c.ok {
				t.Errorf("err=%v, want ok=%v", err, c.ok)
			}
		})
	}
}

func TestStatusIsWrittenAsTheAPIStoresIt(t *testing.T) {
	b, err := json.Marshal(api.WakeRequestStatus{LastActive: &metav1.Time{Time: time.Now()}})
	if err != nil || strings.Contains(string(b), "phase") || strings.Contains(string(b), "message") {
		t.Errorf("the activator would overwrite the controller's fields: %s %v", b, err)
	}
}
