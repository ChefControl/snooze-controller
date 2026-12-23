package activator

import (
	"bufio"
	"context"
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
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	k8stesting "k8s.io/client-go/testing"

	"snooze/controller/internal/api"
)

func ok(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok") }

// blockedLive makes the API server say that the machine is about to sleep, while the watch still shows
// it as awake.
func (w *world) blockedLive(blocked *atomic.Bool) {
	w.stop() // the fake API server doesn't take new reactions while it is in use
	defer w.start()
	w.cs.PrependReactor("get", "nodes", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if !blocked.Load() {
			return false, nil, nil
		}
		o, err := w.cs.Tracker().Get(a.GetResource(), "", a.(k8stesting.GetAction).GetName())
		if err != nil {
			return true, nil, err
		}
		n := o.(*corev1.Node).DeepCopy()
		n.Annotations[api.AnnoBlocked] = time.Now().Format(time.RFC3339Nano)
		return true, n, nil
	})
}

// The first caller creates the wake request and finds the machine blocked. The second one finds that
// request, but must not go by the cache, which doesn't know about the block yet.
func TestNobodySlipsThroughOnAnOldCache(t *testing.T) {
	var served atomic.Int32
	w := newWorld(t, webApp(t, func(rw http.ResponseWriter, r *http.Request) { served.Add(1); ok(rw, r) }))
	var blocked atomic.Bool
	w.blockedLive(&blocked)
	w.wake()
	if a := get(fresh(), "http://"+w.front+"/"); a.body != "ok" { // the pod has passed its check
		t.Fatalf("%+v", a)
	}
	blocked.Store(true)
	w.deleteRequests()
	eventually(t, "the activator knows that its request is gone", func() bool {
		s := w.a.service("video/encoder")
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.req == nil
	})
	before := served.Load()
	got := make(chan answer, 20)
	for range cap(got) {
		go func() { got <- get(fresh(), "http://"+w.front+"/") }()
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(200 * time.Millisecond)
	if n := served.Load() - before; n != 0 {
		t.Fatalf("%d callers were let through to a machine that is about to sleep", n)
	}
	blocked.Store(false)
	for range cap(got) {
		if a := <-got; a.body != "ok" {
			t.Errorf("%+v", a)
		}
	}
}

func fresh() *http.Client { return &http.Client{Transport: &http.Transport{DisableKeepAlives: true}} }

// Once the controller may have ended the wake request, a new write of the last use doesn't prove that
// the machine is still awake.
func TestAGapInTheRequestAsksAgain(t *testing.T) {
	w := newWorld(t, webApp(t, ok))
	w.wake()
	get(fresh(), "http://"+w.front+"/")
	w.stop() // no more reports from here on
	s := w.a.service("video/encoder")
	if !s.isOpen("main") {
		t.Fatal("not open after a request")
	}
	later := time.Now().Add(time.Hour)
	w.a.beat.Store(&later)
	s.mu.Lock()
	req := s.req
	s.mu.Unlock()
	check(t, s.write(ctx, req, later))
	if s.isOpen("main") {
		t.Error("open without another look at the machine")
	}
	if _, err := s.tryOpen(ctx, "main"); err != nil {
		t.Fatal(err)
	}
	if !s.isOpen("main") {
		t.Error("still closed after it")
	}
	check(t, s.write(ctx, req, later.Add(time.Minute))) // no gap this time
	if !s.isOpen("main") {
		t.Error("closed although the request was there all along")
	}
}

// An upload that stops halfway doesn't keep its caller, or the machine, waiting for ever.
func TestStalledUpload(t *testing.T) {
	for name, head := range map[string]string{
		"with a length": "Content-Length: 10\r\n\r\nhal",
		"chunked":       "Transfer-Encoding: chunked\r\n\r\n3\r\nhal\r\n",
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, webApp(t, ok), holdFor(300*time.Millisecond))
			c, err := net.Dial("tcp", w.front)
			check(t, err)
			defer c.Close()
			io.WriteString(c, "POST / HTTP/1.1\r\nHost: a\r\n"+head)
			c.SetDeadline(time.Now().Add(5 * time.Second))
			resp, err := http.ReadResponse(bufio.NewReader(c), nil)
			check(t, err)
			if resp.StatusCode != http.StatusServiceUnavailable {
				t.Errorf("status %d", resp.StatusCode)
			}
			eventually(t, "nothing is in use", func() bool {
				s := w.a.service("video/encoder")
				s.mu.Lock()
				defer s.mu.Unlock()
				return s.inflight == 0 && s.waiting == 0
			})
			if n := w.a.spooled.Load(); n != 0 {
				t.Errorf("%d bytes are still in memory", n)
			}
		})
	}
}

// The pod answers without reading the upload, and the caller stops sending. The answer must still arrive.
func TestAnswerToAnUnfinishedUpload(t *testing.T) {
	w := newWorld(t, webApp(t, func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "too large", http.StatusRequestEntityTooLarge)
	}), holdFor(time.Second))
	w.wake()
	get(fresh(), "http://"+w.front+"/") // so that the upload isn't held
	c, err := net.Dial("tcp", w.front)
	check(t, err)
	defer c.Close()
	io.WriteString(c, "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 10\r\n\r\nhal")
	c.SetDeadline(time.Now().Add(8 * time.Second))
	resp, err := http.ReadResponse(bufio.NewReader(c), nil)
	check(t, err)
	if resp.StatusCode != http.StatusRequestEntityTooLarge && resp.StatusCode != http.StatusBadGateway {
		t.Errorf("status %d", resp.StatusCode)
	}
	eventually(t, "nothing is in use", func() bool {
		s := w.a.service("video/encoder")
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.inflight == 0
	})
}

// A caller that gave up during the wake has probably tried again. Its first try must not arrive as well.
func TestAbandonedUploads(t *testing.T) {
	big := strings.Repeat("x", 300<<10)
	for name, req := range map[string]string{
		"small":     "Content-Length: 5\r\n\r\nhello",
		"chunked":   "Transfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n",
		"large":     fmt.Sprintf("Content-Length: %d\r\n\r\n%s", len(big), big),
		"half sent": fmt.Sprintf("Content-Length: %d\r\n\r\n%s", 2*len(big), big),
	} {
		t.Run(name, func(t *testing.T) {
			var arrived atomic.Int32
			w := newWorld(t, webApp(t, func(w http.ResponseWriter, r *http.Request) { arrived.Add(1) }))
			for range 3 {
				c, err := net.Dial("tcp", w.front)
				check(t, err)
				_, err = io.WriteString(c, "POST / HTTP/1.1\r\nHost: a\r\n"+req)
				check(t, err)
				time.Sleep(50 * time.Millisecond)
				c.Close()
			}
			eventually(t, "the activator noticed", func() bool {
				s := w.a.service("video/encoder")
				s.mu.Lock()
				defer s.mu.Unlock()
				return s.holds == 3 && s.waiting == 0
			})
			w.wake()
			if resp, err := fresh().Post("http://"+w.front+"/", "", strings.NewReader("again")); err != nil || resp.StatusCode != 200 {
				t.Fatalf("%v %v", resp, err)
			}
			if n := arrived.Load(); n != 1 {
				t.Errorf("%d requests arrived, want only the last", n)
			}
		})
	}
}

// Uploads of any size arrive complete, also when they are larger than what is kept in memory.
func TestHeldUploadsArriveComplete(t *testing.T) {
	const size = maxSpool + 3<<20
	w := newWorld(t, webApp(t, func(w http.ResponseWriter, r *http.Request) {
		sum, n := 0, 0
		buf := make([]byte, 64<<10)
		for {
			k, err := r.Body.Read(buf)
			for _, b := range buf[:k] {
				n++
				sum = (sum*31 + int(b)) % 1_000_003
			}
			if err != nil {
				fmt.Fprintf(w, "%d %d %v", n, sum, err)
				return
			}
		}
	}))
	want, body := 0, make([]byte, size)
	for i := range body {
		body[i] = byte(i * 7 >> 3)
		want = (want*31 + int(body[i])) % 1_000_003
	}
	got := make(chan answer, 2)
	for _, r := range []io.Reader{strings.NewReader(string(body)), struct{ io.Reader }{strings.NewReader(string(body))}} { // the second is chunked
		go func() {
			resp, err := fresh().Post("http://"+w.front+"/", "", r)
			if err != nil {
				got <- answer{err: err}
				return
			}
			defer resp.Body.Close()
			b, err := io.ReadAll(resp.Body)
			got <- answer{resp.StatusCode, string(b), err}
		}()
	}
	eventually(t, "the memory for them is full", func() bool { return w.a.spooled.Load() >= 2*maxSpool })
	time.Sleep(50 * time.Millisecond)
	if n := w.a.spooled.Load(); n > 2*maxSpool+256<<10 {
		t.Errorf("%d bytes in memory", n)
	}
	w.wake()
	for range cap(got) {
		if a := <-got; a.err != nil || a.body != fmt.Sprintf("%d %d EOF", size, want) {
			t.Errorf("%+v, want %d %d", a, size, want)
		}
	}
	if n := w.a.spooled.Load(); n != 0 {
		t.Errorf("%d bytes are still in memory", n)
	}
}

// A body that never ends must not have to end before the pod sees its beginning.
func TestHeldStreamStartsRightAway(t *testing.T) {
	w := newWorld(t, webApp(t, func(w http.ResponseWriter, r *http.Request) {
		b := make([]byte, 5)
		io.ReadFull(r.Body, b)
		http.NewResponseController(w).EnableFullDuplex()
		fmt.Fprintf(w, "got %s", b)
	}))
	pr, pw := io.Pipe()
	defer pw.Close()
	got := make(chan answer, 1)
	go func() {
		resp, err := fresh().Post("http://"+w.front+"/", "", pr)
		if err != nil {
			got <- answer{err: err}
			return
		}
		b := make([]byte, 9)
		_, err = io.ReadFull(resp.Body, b)
		got <- answer{resp.StatusCode, string(b), err}
	}()
	pw.Write([]byte("hello"))
	eventually(t, "it is held", func() bool { return len(w.requests()) == 1 })
	w.wake()
	select {
	case a := <-got:
		if a.body != "got hello" {
			t.Errorf("%+v", a)
		}
	case <-time.After(5 * time.Second):
		t.Error("the answer waits for the end of the stream")
	}
}

// addPods puts more pods of the service on the machine.
func (w *world) addPods(names ...string) {
	w.t.Helper()
	first, err := w.cs.CoreV1().Pods("video").Get(ctx, "encoder-1", metav1.GetOptions{})
	check(w.t, err)
	slice, err := w.cs.DiscoveryV1().EndpointSlices("video").Get(ctx, "encoder-snooze-x", metav1.GetOptions{})
	check(w.t, err)
	slice, yes := slice.DeepCopy(), true
	for _, name := range names {
		p := first.DeepCopy()
		p.Name, p.UID, p.ResourceVersion = name, types.UID(name), ""
		_, err = w.cs.CoreV1().Pods("video").Create(ctx, p, metav1.CreateOptions{})
		check(w.t, err)
		slice.Endpoints = append(slice.Endpoints, discoveryv1.Endpoint{Addresses: []string{"127.0.0.1"}, Conditions: discoveryv1.EndpointConditions{Ready: &yes},
			TargetRef: &corev1.ObjectReference{Kind: "Pod", Name: name, UID: p.UID}})
	}
	_, err = w.cs.DiscoveryV1().EndpointSlices("video").Update(ctx, slice, metav1.UpdateOptions{})
	check(w.t, err)
}

func TestReplicasShareTheWork(t *testing.T) {
	w := newWorld(t, webApp(t, ok))
	w.addPods("encoder-2")
	w.wake()
	s := w.a.service("video/encoder")
	backends := func(want int) {
		t.Helper()
		eventually(t, "the pods are known", func() bool {
			n, err := w.a.nodes.Get("gpu")
			return err == nil && awake(n) && len(s.backends(n, "main")) == want
		})
	}
	backends(2)
	count := func(n int) map[string]int {
		t.Helper()
		got := map[string]int{}
		for range n {
			to, err := s.acquire(ctx, "main", "")
			check(t, err)
			got[to.pod.Name]++
		}
		return got
	}
	if got := count(100); got["encoder-1"] < 40 || got["encoder-2"] < 40 {
		t.Errorf("100 callers went to %v", got)
	}
	w.addPods("encoder-3") // joins while the others work
	backends(3)
	eventually(t, "the new pod gets its share", func() bool { return count(3)["encoder-3"] == 1 })

	// A connection stays with its pod.
	for range 10 {
		if to, err := s.acquire(ctx, "main", "encoder-2"); err != nil || to.pod.Name != "encoder-2" {
			t.Fatalf("%s %v", to.pod.Name, err)
		}
	}
}

// The service has moved to another machine, but the old pod still works on an answer.
func TestTheMachineOfALongAnswerIsReported(t *testing.T) {
	release := make(chan struct{})
	w := newWorld(t, webApp(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/long" {
			<-release
		}
		ok(w, r)
	}))
	w.wake()
	_, err := w.cs.CoreV1().Nodes().Create(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-2",
		Labels: map[string]string{api.LabelState: api.StateAwake}, Annotations: map[string]string{api.AnnoSince: time.Now().Format(time.RFC3339Nano)}}}, metav1.CreateOptions{})
	check(t, err)
	long := make(chan answer, 1)
	go func() { long <- get(fresh(), "http://"+w.front+"/long") }()
	eventually(t, "the long request runs", func() bool {
		w.a.mu.Lock()
		defer w.a.mu.Unlock()
		return len(w.a.flows) == 1
	})

	// What Kubernetes does during a rollout to the other machine.
	old, err := w.cs.CoreV1().Pods("video").Get(ctx, "encoder-1", metav1.GetOptions{})
	check(t, err)
	next := old.DeepCopy()
	next.Name, next.UID, next.ResourceVersion, next.Spec.NodeName = "encoder-2", "encoder-2", "", "gpu-2"
	next.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	_, err = w.cs.CoreV1().Pods("video").Create(ctx, next, metav1.CreateOptions{})
	check(t, err)
	old, now := old.DeepCopy(), metav1.Now()
	old.DeletionTimestamp, old.Finalizers = &now, []string{"x"}
	_, err = w.cs.CoreV1().Pods("video").Update(ctx, old, metav1.UpdateOptions{})
	check(t, err)
	w.deleteRequests()
	on := func(node string) *api.WakeRequest {
		for _, r := range w.requests() {
			if r.Spec.Node == node {
				return &r
			}
		}
		return nil
	}
	eventually(t, "both machines are needed", func() bool { return on("gpu") != nil && on("gpu-2") != nil })
	at := time.Now()
	eventually(t, "the old one goes on being reported", func() bool {
		r := on("gpu")
		return r != nil && r.Status.LastActive != nil && r.Status.LastActive.After(at)
	})
	close(release)
	if a := <-long; a.body != "ok" {
		t.Errorf("the long answer: %+v", a)
	}
}

// If the last use can't be written, the report must not say that everything is.
func TestNoReportWithoutTheOtherMachines(t *testing.T) {
	w := newWorld(t, webApp(t, ok))
	w.stop()
	s := w.a.service("video/encoder")
	s.usedOn("gpu-2", time.Now())
	fail := true
	w.dyn.PrependReactor("*", "wakerequests", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if fail && a.GetVerb() != "list" {
			return true, nil, errors.New("the API server is busy")
		}
		return false, nil, nil
	})
	before := w.heard()
	if err := w.a.report(ctx); err == nil || !w.heard().Equal(before) {
		t.Fatalf("vouched for a use that isn't written: %v", err)
	}
	fail = false
	check(t, w.a.report(ctx))
	if r := w.requests(); len(r) != 1 || r[0].Spec.Node != "gpu-2" {
		t.Errorf("the use was forgotten: %+v", r)
	}
}

// A pod whose probe command has just started to fail has a fresh result too, but not a good one.
func TestProbeCommandThatFails(t *testing.T) {
	c := corev1.Container{ReadinessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{}}, PeriodSeconds: 10, FailureThreshold: 3}}
	for _, x := range []struct {
		status  corev1.ConditionStatus
		changed time.Duration
		awake   time.Duration
		ok      bool
	}{
		{corev1.ConditionFalse, time.Second, 2 * time.Second, false},
		{corev1.ConditionTrue, time.Second, 2 * time.Second, true},
		{corev1.ConditionTrue, time.Hour, 2 * time.Second, false},
		{corev1.ConditionTrue, time.Hour, time.Minute, true},
		{corev1.ConditionFalse, time.Hour, time.Minute, false},
	} {
		p := &corev1.Pod{Status: corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: x.status,
			LastTransitionTime: metav1.NewTime(time.Now().Add(-x.changed))}}}}
		if err := probe(ctx, p, c, time.Now().Add(-x.awake)); (err == nil) != x.ok {
			t.Errorf("%s for %s, awake for %s: %v", x.status, x.changed, x.awake, err)
		}
	}
}

// The listener closes while it still looks at what a caller says. This is for the race detector.
func TestCloseWhileSniffing(t *testing.T) {
	w := newWorld(t, webApp(t, ok))
	for range 50 {
		c, cancel := context.WithCancel(ctx)
		l := &listener{svc: w.a.service("video/encoder"), port: "main", kind: web, ctx: c, web: make(chan net.Conn)}
		server, caller := net.Pipe()
		var wg sync.WaitGroup
		wg.Go(func() { l.handle(server) })
		wg.Go(func() { caller.Write([]byte("GET / HTTP/1.1\r\n")) })
		wg.Go(cancel)
		wg.Wait()
		caller.Close()
	}
}

// Whoever can write EndpointSlices in a namespace must not get at another service's port.
func TestSlicesDoNotHandOutPorts(t *testing.T) {
	w := newWorld(t, webApp(t, ok))
	w.wake()
	name := "main"
	_, err := w.dyn.Resource(api.WakePolicies).Namespace("video").Get(ctx, "encoder", metav1.GetOptions{})
	check(t, err)
	_, err = w.cs.DiscoveryV1().EndpointSlices("other").Create(ctx, &discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{Name: "evil-activator", Namespace: "other",
		Labels: map[string]string{discoveryv1.LabelServiceName: "evil", api.LabelManagedBy: api.ManagedBy}},
		Ports: []discoveryv1.EndpointPort{{Name: &name, Port: &w.port}}}, metav1.CreateOptions{})
	check(t, err)
	time.Sleep(100 * time.Millisecond)
	w.a.sync()
	w.a.mu.Lock()
	owner := w.a.ports[w.port].svc.key()
	w.a.mu.Unlock()
	if owner != "video/encoder" {
		t.Errorf("the port belongs to %s", owner)
	}
}
