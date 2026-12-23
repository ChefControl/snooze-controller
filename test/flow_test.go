package test

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"

	"snooze/controller/internal/activator"
	"snooze/controller/internal/api"
)

const hold = 6 * time.Second

// hostIP is an address of this computer that is not loopback: the API server refuses loopback
// addresses as endpoints.
var hostIP = sync.OnceValue(func() string {
	addrs, _ := net.InterfaceAddrs()
	for _, a := range addrs {
		if n, ok := a.(*net.IPNet); ok && n.IP.To4() != nil && !n.IP.IsLoopback() && !n.IP.IsLinkLocalUnicast() {
			return n.IP.String()
		}
	}
	return ""
})

// startActivator runs an activator and what Kubernetes does for its pod.
func startActivator(t *testing.T) (stop func()) {
	t.Helper()
	if hostIP() == "" {
		t.Fatal("this computer has no network address to use for the pods")
	}
	cs, dyn := clients(t, as("snooze-activator"))
	name := fmt.Sprintf("activator-%d", time.Now().UnixNano())
	a := activator.New(activator.Config{Namespace: system, Name: name, Bind: hostIP(), Hold: hold,
		ReportEvery: 200 * time.Millisecond, Check: 50 * time.Millisecond, Sniff: 200 * time.Millisecond}, cs, dyn.Dynamic)
	stopRun := background(t, a.Run)
	root, _ := clients(t, admin)
	newPod(t, root, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: system, Labels: map[string]string{"app.kubernetes.io/name": "snooze-activator"}},
		Spec: corev1.PodSpec{NodeName: "always-on", Containers: []corev1.Container{{Name: "activator", Image: "snooze"}}}})
	stop = sync.OnceFunc(func() {
		stopRun()
		root.CoreV1().Pods(system).Delete(ctx, name, now0)
	})
	t.Cleanup(stop)
	return stop
}

var now0 = metav1.DeleteOptions{GracePeriodSeconds: new(int64)}

func newPod(t *testing.T, cs kubernetes.Interface, p *corev1.Pod) *corev1.Pod {
	t.Helper()
	p, err := cs.CoreV1().Pods(p.Namespace).Create(ctx, p, metav1.CreateOptions{})
	check(t, err)
	p.Status = corev1.PodStatus{Phase: corev1.PodRunning, PodIP: hostIP(), PodIPs: []corev1.PodIP{{IP: hostIP()}},
		ContainerStatuses: []corev1.ContainerStatus{{Name: p.Spec.Containers[0].Name, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}},
		Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now()}}}
	p, err = cs.CoreV1().Pods(p.Namespace).UpdateStatus(ctx, p, metav1.UpdateOptions{})
	check(t, err)
	return p
}

// encoder is the app in the design's example. It answers an upload at once and goes on working in the
// background. Its pod runs on a machine, and it notices when it is asked for anything while that sleeps.
type encoder struct {
	t       *testing.T
	m       *machine
	ns      string
	busy    atomic.Bool
	stuck   atomic.Bool // the busy probe gets no answer
	uploads atomic.Int32
}

func newEncoder(t *testing.T, m *machine, quiet time.Duration) *encoder {
	t.Helper()
	cs, c := clients(t, admin)
	e := &encoder{t: t, m: m, ns: "video-" + m.name}
	_, err := cs.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: e.ns}}, metav1.CreateOptions{})
	check(t, err)

	mux := http.NewServeMux()
	mux.HandleFunc("/ready", func(w http.ResponseWriter, _ *http.Request) { e.awake("the readiness probe") })
	mux.HandleFunc("/busy", func(w http.ResponseWriter, r *http.Request) {
		if e.stuck.Load() {
			<-r.Context().Done()
			return
		}
		if !e.busy.Load() {
			w.WriteHeader(http.StatusNoContent)
		}
	})
	mux.HandleFunc("/upload", func(w http.ResponseWriter, r *http.Request) {
		e.awake("an upload")
		io.Copy(io.Discard, r.Body)
		e.uploads.Add(1)
		io.WriteString(w, "upload received")
	})
	l, err := net.Listen("tcp", net.JoinHostPort(hostIP(), "0"))
	check(t, err)
	srv := &http.Server{Handler: mux}
	go srv.Serve(l)
	t.Cleanup(func() { srv.Close() })
	port := int32(l.Addr().(*net.TCPAddr).Port)

	label := map[string]string{"app": "encoder"}
	pod := newPod(t, cs, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "encoder", Namespace: e.ns, Labels: label},
		Spec: corev1.PodSpec{NodeName: m.name, Containers: []corev1.Container{{Name: "app", Image: "encoder",
			ReadinessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/ready", Port: intstr.FromInt32(port)}}}}}}})
	_, err = cs.CoreV1().Services(e.ns).Create(ctx, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "encoder"},
		Spec: corev1.ServiceSpec{Selector: label, Ports: []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromInt32(port)}}}}, metav1.CreateOptions{})
	check(t, err)
	// What Kubernetes makes of the two services. A pod is still listed as ready while its machine sleeps.
	e.slice("encoder", "encoder-direct", pod, port)
	e.slice("encoder-snooze", "encoder-snooze-1", pod, port)

	p := &api.WakePolicy{TypeMeta: metav1.TypeMeta{APIVersion: api.Group + "/" + api.Version, Kind: "WakePolicy"},
		ObjectMeta: metav1.ObjectMeta{Name: "encoder", Namespace: e.ns},
		Spec: api.WakePolicySpec{Selector: label, Service: "encoder", QuietTime: metav1.Duration{Duration: quiet},
			BusyProbe: &api.BusyProbe{Path: "/busy", Port: int(port), Interval: metav1.Duration{Duration: time.Second}}}}
	u, err := runtime.DefaultUnstructuredConverter.ToUnstructured(p)
	check(t, err)
	_, err = c.Dynamic.Resource(api.WakePolicies).Namespace(e.ns).Create(ctx, &unstructured.Unstructured{Object: u}, metav1.CreateOptions{})
	check(t, err)
	t.Cleanup(func() {
		c.Dynamic.Resource(api.WakePolicies).Namespace(e.ns).Delete(ctx, "encoder", metav1.DeleteOptions{})
		cs.CoreV1().Pods(e.ns).Delete(ctx, "encoder", now0)
		for _, r := range list(t, c) {
			if r.Spec.Node == m.name {
				c.Dynamic.Resource(api.WakeRequests).Delete(ctx, r.Name, metav1.DeleteOptions{})
			}
		}
	})
	return e
}

func (e *encoder) awake(what string) {
	if e.m.isAsleep() {
		e.t.Errorf("%s reached a machine that is asleep", what)
	}
}

func (e *encoder) slice(service, name string, pod *corev1.Pod, port int32) {
	e.t.Helper()
	portName, yes, tcp := "http", true, corev1.ProtocolTCP
	_, err := e.m.cs.DiscoveryV1().EndpointSlices(e.ns).Create(ctx, &discoveryv1.EndpointSlice{
		ObjectMeta:  metav1.ObjectMeta{Name: name, Labels: map[string]string{discoveryv1.LabelServiceName: service, api.LabelManagedBy: "endpointslice-controller.k8s.io"}},
		AddressType: discoveryv1.AddressTypeIPv4,
		Endpoints: []discoveryv1.Endpoint{{Addresses: []string{pod.Status.PodIP}, NodeName: &pod.Spec.NodeName, Conditions: discoveryv1.EndpointConditions{Ready: &yes},
			TargetRef: &corev1.ObjectReference{Kind: "Pod", Namespace: e.ns, Name: pod.Name, UID: pod.UID}}},
		Ports: []discoveryv1.EndpointPort{{Name: &portName, Port: &port, Protocol: &tcp}}}, metav1.CreateOptions{})
	check(e.t, err)
}

// address is where the service leads, as kube-proxy would read it.
func (e *encoder) address() string {
	l, err := e.m.cs.DiscoveryV1().EndpointSlices(e.ns).List(ctx, metav1.ListOptions{LabelSelector: discoveryv1.LabelServiceName + "=encoder"})
	check(e.t, err)
	var all []string
	for _, s := range l.Items {
		for _, ep := range s.Endpoints {
			all = append(all, fmt.Sprintf("%s:%d", ep.Addresses[0], *s.Ports[0].Port))
		}
	}
	if len(all) != 1 {
		return ""
	}
	return all[0]
}

// managed: the service leads to the activator and nowhere else.
func (e *encoder) managed() bool {
	svc, err := e.m.cs.CoreV1().Services(e.ns).Get(ctx, "encoder", metav1.GetOptions{})
	check(e.t, err)
	return len(svc.Spec.Selector) == 0 && e.address() != ""
}

var fresh = &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}

func (e *encoder) upload() (int, string) {
	resp, err := fresh.Post("http://"+e.address()+"/upload", "video/mp4", strings.NewReader(strings.Repeat("v", 100_000)))
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func (e *encoder) mustUpload() {
	e.t.Helper()
	if code, body := e.upload(); code != 200 || body != "upload received" {
		e.t.Fatalf("upload: %d %s", code, body)
	}
}

// reasons lists why the machine is awake.
func (e *encoder) reasons() string {
	_, c := clients(e.t, admin)
	var out []string
	for _, r := range list(e.t, c) {
		if r.Spec.Node == e.m.name {
			out = append(out, strings.SplitN(r.Spec.Because.String(), " ", 2)[0])
		}
	}
	return strings.Join(out, " ") // sorted by name: busy, traffic
}

// site is one zone with a relay, a controller and an activator.
func site(t *testing.T, name string) (m *machine, stopController, stopActivator func()) {
	t.Helper()
	install(t)
	newNode(t, name+"-on", name, nil)
	m = newMachine(t, name+"-gpu", name, "02:00:00:00:01:01")
	startRelay(t, name+"-on", m.signal)
	return m, startController(t), startActivator(t)
}

// TestVideoUpload is the design's example from start to finish, with both programs restarted on the way.
func TestVideoUpload(t *testing.T) {
	m, stopController, stopActivator := site(t, "upload")
	e := newEncoder(t, m, 2*time.Second)
	eventually(t, "the service leads to the activator", e.managed)
	eventually(t, "the machine sleeps, with its pod running", m.isAsleep)

	e.busy.Store(true) // it starts to encode as soon as the upload is in
	e.mustUpload()
	if signals, _ := m.counts(); signals == 0 || m.isAsleep() {
		t.Error("answered without a wake")
	}
	eventually(t, "it is busy", func() bool { return strings.HasPrefix(e.reasons(), "busy") })
	eventually(t, "the traffic is quiet", func() bool { return e.reasons() == "busy" })

	stopController()
	stopActivator()
	time.Sleep(300 * time.Millisecond)
	startController(t)
	startActivator(t)
	always(t, 4*time.Second, "it encodes, so the machine stays awake", func() bool {
		return !m.isAsleep() && m.state() == api.StateAwake && e.reasons() == "busy"
	})
	e.busy.Store(false)
	eventually(t, "done, so it sleeps again", m.isAsleep)
	if r := e.reasons(); r != "" {
		t.Errorf("still there: %s", r)
	}
	eventually(t, "the restarted activator has the service", e.managed)
	e.mustUpload()
}

// While the activator is gone, whatever was in use stays in use, and it carries on when it is back.
func TestActivatorIsGone(t *testing.T) {
	m, _, stopActivator := site(t, "gone")
	e := newEncoder(t, m, 2*time.Second)
	eventually(t, "the service leads to the activator", e.managed)
	eventually(t, "the machine sleeps", m.isAsleep)
	e.mustUpload()
	stopActivator()
	always(t, 5*time.Second, "nobody knows whether it is in use, so it stays awake", func() bool { return !m.isAsleep() && e.reasons() != "" })
	startActivator(t)
	eventually(t, "the activator says it is quiet", m.isAsleep)
}

func TestFailedWake(t *testing.T) {
	m, _, _ := site(t, "failed")
	e := newEncoder(t, m, 2*time.Second)
	eventually(t, "the service leads to the activator", e.managed)
	eventually(t, "the machine sleeps", m.isAsleep)
	m.set(true) // unplugged
	if code, _ := e.upload(); code != http.StatusServiceUnavailable {
		t.Errorf("got %d from a machine that is off", code)
	}
	eventually(t, "it is marked as snoozing again, and nothing asks for it", func() bool {
		return m.state() == api.StateSnoozing && e.reasons() == ""
	})
	m.set(false)
	e.mustUpload() // the next caller tries again at once
}

func TestStuckProbe(t *testing.T) {
	m, _, _ := site(t, "stuck")
	e := newEncoder(t, m, time.Second)
	e.stuck.Store(true)
	eventually(t, "the service leads to the activator", e.managed)
	eventually(t, "no answer counts as busy", func() bool { return e.reasons() == "busy" })
	always(t, 3*time.Second, "work is never cut off", func() bool { return !m.isAsleep() })
	eventually(t, "a warning", func() bool {
		l, err := m.cs.CoreV1().Events("default").List(ctx, metav1.ListOptions{FieldSelector: "involvedObject.name=" + m.name + ",reason=BusyProbeFailed"})
		return err == nil && len(l.Items) > 0
	})
	e.stuck.Store(false)
	eventually(t, "it answers idle, so the machine sleeps", m.isAsleep)
}

// Callers arrive at every moment of falling asleep and waking up. None of them may reach a sleeping
// machine (the app would notice), and every one gets an answer.
func TestLastSecondArrivals(t *testing.T) {
	m, _, _ := site(t, "race")
	e := newEncoder(t, m, time.Second)
	eventually(t, "the service leads to the activator", e.managed)
	// With a quiet time of 1 s and a grace of 1 s, it goes to sleep about 2.5 s after the last call.
	var sent int32
	for end := time.Now().Add(18 * time.Second); time.Now().Before(end); {
		e.mustUpload()
		sent++
		time.Sleep(2*time.Second + time.Duration(rand.IntN(1500))*time.Millisecond)
	}
	if n := e.uploads.Load(); n != sent {
		t.Errorf("%d uploads arrived, %d were sent", n, sent)
	}
	if _, slept := m.counts(); slept < 2 {
		t.Errorf("it slept only %d times, so this proves little", slept)
	}
}

// A connection that stays open while the machine sleeps goes on where it was.
func TestConnectionOutlivesASleep(t *testing.T) {
	m, _, _ := site(t, "long")
	e := newEncoder(t, m, time.Second)
	eventually(t, "the service leads to the activator", e.managed)
	c, err := net.Dial("tcp", e.address())
	check(t, err)
	defer c.Close()
	r := bufio.NewReader(c)
	for range 2 {
		c.SetDeadline(time.Now().Add(15 * time.Second))
		fmt.Fprintf(c, "GET /ready HTTP/1.1\r\nHost: encoder\r\n\r\n")
		resp, err := http.ReadResponse(r, nil)
		check(t, err)
		resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Fatalf("got %d", resp.StatusCode)
		}
		eventually(t, "an idle connection doesn't keep it awake", m.isAsleep)
	}
}

func TestServiceIsGivenBack(t *testing.T) {
	m, _, _ := site(t, "back")
	e := newEncoder(t, m, time.Second)
	eventually(t, "the service leads to the activator", e.managed)
	_, c := clients(t, admin)
	check(t, c.Dynamic.Resource(api.WakePolicies).Namespace(e.ns).Delete(ctx, "encoder", metav1.DeleteOptions{}))
	eventually(t, "the service has its selector again", func() bool {
		svc, err := m.cs.CoreV1().Services(e.ns).Get(ctx, "encoder", metav1.GetOptions{})
		check(t, err)
		_, err = m.cs.CoreV1().Services(e.ns).Get(ctx, "encoder-snooze", metav1.GetOptions{})
		return svc.Spec.Selector["app"] == "encoder" && len(svc.Labels) == 0 && len(svc.Annotations) == 0 && apierrors.IsNotFound(err)
	})
}

// Each program can do its own work (every other test here runs with the chart's permissions) and
// nothing beyond it.
func TestPermissions(t *testing.T) {
	install(t)
	_, root := clients(t, admin)
	r, err := root.CreateRequest(ctx, api.NewRequest("nowhere", api.Because{Service: "a/b"}))
	check(t, err)
	defer root.DeleteRequest(ctx, r)
	body, _ := json.Marshal(map[string]any{"metadata": map[string]any{"labels": map[string]string{"x": "y"}}})
	for account, forbidden := range map[string]map[string]func(kubernetes.Interface, api.Client) error{
		"snooze-activator": {
			"end a wake request": func(_ kubernetes.Interface, c api.Client) error { return c.DeleteRequest(ctx, r) },
			"change a wake request's reason": func(_ kubernetes.Interface, c api.Client) error {
				return c.AnnotateRequest(ctx, r.Name, "x", "y")
			},
			"change a node": func(cs kubernetes.Interface, _ api.Client) error {
				_, err := cs.CoreV1().Nodes().Patch(ctx, "x", types.MergePatchType, body, metav1.PatchOptions{})
				return err
			},
			"change a service": func(cs kubernetes.Interface, _ api.Client) error {
				_, err := cs.CoreV1().Services("default").Patch(ctx, "kubernetes", types.MergePatchType, body, metav1.PatchOptions{})
				return err
			},
			"write a relay's report": func(cs kubernetes.Interface, _ api.Client) error {
				_, err := cs.CoordinationV1().Leases(system).Patch(ctx, "other", types.MergePatchType, body, metav1.PatchOptions{})
				return err
			},
			"hand out ports": func(cs kubernetes.Interface, _ api.Client) error {
				_, err := cs.CoreV1().ConfigMaps(system).Patch(ctx, api.PortsMap, types.MergePatchType, body, metav1.PatchOptions{})
				return err
			},
		},
		"snooze-relay": {
			"create a wake request": func(_ kubernetes.Interface, c api.Client) error {
				_, err := c.CreateRequest(ctx, api.NewRequest("x", api.Because{Service: "a/c"}))
				return err
			},
			"change a node": func(cs kubernetes.Interface, _ api.Client) error {
				_, err := cs.CoreV1().Nodes().Patch(ctx, "x", types.MergePatchType, body, metav1.PatchOptions{})
				return err
			},
			"write the activator's report": func(cs kubernetes.Interface, _ api.Client) error {
				_, err := cs.CoreV1().ConfigMaps(system).Patch(ctx, api.ReportMap, types.MergePatchType, body, metav1.PatchOptions{})
				return err
			},
			"create the activator's report": func(cs kubernetes.Interface, _ api.Client) error {
				_, err := cs.CoreV1().ConfigMaps(system).Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: api.ReportMap}}, metav1.CreateOptions{})
				return err
			},
			"read pods": func(cs kubernetes.Interface, _ api.Client) error {
				_, err := cs.CoreV1().Pods("").List(ctx, metav1.ListOptions{})
				return err
			},
		},
		"snooze-controller": {
			"read secrets": func(cs kubernetes.Interface, _ api.Client) error {
				_, err := cs.CoreV1().Secrets("default").List(ctx, metav1.ListOptions{})
				return err
			},
			"read other ConfigMaps": func(cs kubernetes.Interface, _ api.Client) error {
				_, err := cs.CoreV1().ConfigMaps(system).Get(ctx, "other", metav1.GetOptions{})
				return err
			},
			"write the activator's report": func(cs kubernetes.Interface, _ api.Client) error {
				_, err := cs.CoreV1().ConfigMaps(system).Patch(ctx, api.ReportMap, types.MergePatchType, body, metav1.PatchOptions{})
				return err
			},
			"create a job elsewhere": func(cs kubernetes.Interface, _ api.Client) error {
				return cs.BatchV1().Jobs("default").Delete(ctx, "x", metav1.DeleteOptions{})
			},
			"write a policy": func(_ kubernetes.Interface, c api.Client) error {
				return c.Dynamic.Resource(api.WakePolicies).Namespace("default").Delete(ctx, "x", metav1.DeleteOptions{})
			},
		},
	} {
		cs, c := clients(t, as(account))
		for what, try := range forbidden {
			if err := try(cs, c); !apierrors.IsForbidden(err) {
				t.Errorf("%s may %s: %v", account, what, err)
			}
		}
	}
}
