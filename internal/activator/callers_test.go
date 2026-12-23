package activator

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"snooze/controller/internal/api"
)

func (w *world) counts() (waiting, inflight int) {
	s := w.a.service("video/encoder")
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.waiting, s.inflight
}

// Whatever ends a request early, its caller must never see a success.
func TestNoFalseSuccess(t *testing.T) {
	const n = 50
	for name, c := range map[string]struct {
		awake bool
		end   func(*world)
	}{
		"held, stop":             {false, func(w *world) { w.stop() }},
		"in flight, stop":        {true, func(w *world) { w.stop() }},
		"held, policy deleted":   {false, (*world).deletePolicy},
		"in flight, policy gone": {true, (*world).deletePolicy},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, webApp(t, func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }), named("http"))
			if c.awake {
				w.wake()
			}
			got := make(chan answer, n)
			client := &http.Client{Transport: &http.Transport{}}
			for range n {
				go func() { got <- get(client, "http://"+w.front+"/") }()
			}
			eventually(t, "all callers wait", func() bool {
				waiting, inflight := w.counts()
				return inflight == n && (waiting == n) == !c.awake && (waiting == 0) == c.awake
			})
			time.Sleep(50 * time.Millisecond)
			c.end(w)
			codes := map[int]int{}
			for range n {
				codes[(<-got).code]++
			}
			if codes[200] > 0 || codes[502]+codes[503] < n*9/10 {
				t.Errorf("answers by status code (0 is none at all): %v", codes)
			}
		})
	}
}

func (w *world) deletePolicy() {
	check(w.t, w.dyn.Resource(api.WakePolicies).Namespace("video").Delete(ctx, "encoder", metav1.DeleteOptions{}))
}

func TestHalfClosedWebCaller(t *testing.T) {
	w := newWorld(t, webApp(t, func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(100 * time.Millisecond)
		io.WriteString(w, "real")
	}))
	w.wake()
	c := dialLine(t, w.front)
	c.say("GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
	check(t, c.Conn.(*net.TCPConn).CloseWrite())
	if s, _ := c.r.ReadString('\n'); strings.Contains(s, " 200 ") {
		b, _ := io.ReadAll(c.r)
		if !strings.HasSuffix(string(b), "real") {
			t.Errorf("a success without the answer: %q", b)
		}
	}
}

func TestEvictedPodIsNotTheService(t *testing.T) {
	w := newWorld(t, webApp(t, func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok") }))
	check(t, w.cs.Tracker().Add(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "encoder-0", Namespace: "video", UID: "pod-0", Labels: map[string]string{"app": "encoder"}},
		Spec: corev1.PodSpec{NodeName: "alpha"}, Status: corev1.PodStatus{Phase: corev1.PodFailed, Reason: "Evicted"}}))
	eventually(t, "the activator knows the pod", func() bool { _, err := w.a.pods.Pods("video").Get("encoder-0"); return err == nil })
	go get(http.DefaultClient, "http://"+w.front+"/")
	eventually(t, "a wake request", func() bool { return len(w.requests()) == 1 })
	if n := w.requests()[0].Spec.Node; n != "gpu" {
		t.Errorf("it wakes %s", n)
	}
}

// A port that nobody listens on concerns only its own callers.
func TestOtherPortsDoNotMatter(t *testing.T) {
	w := newWorld(t, webApp(t, func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok") }))
	s, err := w.cs.DiscoveryV1().EndpointSlices("video").Get(ctx, "encoder-snooze-x", metav1.GetOptions{})
	check(t, err)
	s = s.DeepCopy()
	udp, quic, unused, p1, p2 := corev1.ProtocolUDP, "quic", "unused", freePort(t), freePort(t)
	s.Ports = append(s.Ports, discoveryv1.EndpointPort{Name: &quic, Port: &p1, Protocol: &udp}, discoveryv1.EndpointPort{Name: &unused, Port: &p2})
	_, err = w.cs.DiscoveryV1().EndpointSlices("video").Update(ctx, s, metav1.UpdateOptions{})
	check(t, err)
	w.wake()
	if a := get(http.DefaultClient, "http://"+w.front+"/"); a.body != "ok" {
		t.Errorf("%+v", a)
	}
}

func TestAbandonedRequestIsNotDelivered(t *testing.T) {
	got := make(chan string, 9)
	w := newWorld(t, webApp(t, func(_ http.ResponseWriter, r *http.Request) { b, _ := io.ReadAll(r.Body); got <- string(b) }))
	post := func(body string) net.Conn {
		c := dialLine(t, w.front)
		c.say("POST /order HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\n" + body)
		return c
	}
	first := post("first")
	eventually(t, "it is held", func() bool { waiting, _ := w.counts(); return waiting == 1 })
	first.Close()
	eventually(t, "nobody waits any more", func() bool { waiting, inflight := w.counts(); return waiting+inflight == 0 })
	post("again")
	w.wake()
	if b := <-got; b != "again" {
		t.Errorf("delivered %q", b)
	}
}

func TestIgnoredRequestEndsWhenTheMachineSleeps(t *testing.T) {
	arrived := make(chan struct{}, 1)
	w := newWorld(t, webApp(t, func(_ http.ResponseWriter, r *http.Request) { arrived <- struct{}{}; <-r.Context().Done() }),
		func(_ *world, _ *corev1.Pod, p *api.WakePolicySpec, _ *discoveryv1.EndpointPort) {
			p.IgnorePaths = []string{"/health"}
		})
	w.wake()
	eventually(t, "the activator knows", func() bool { n, _ := w.a.nodes.Get("gpu"); return awake(n) })
	got := make(chan answer, 1)
	go func() { got <- get(http.DefaultClient, "http://"+w.front+"/health") }()
	<-arrived
	w.sleep()
	select {
	case a := <-got:
		if a.code != http.StatusBadGateway {
			t.Errorf("%+v", a)
		}
	case <-time.After(5 * time.Second):
		t.Error("it hangs")
	}
}

// After an upgrade, either side can stop sending while the other goes on.
func TestHalfClosedUpgrade(t *testing.T) {
	l := listenLocal(t)
	defer l.Close()
	heard := make(chan string, 1)
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			r := bufio.NewReader(c)
			req, err := http.ReadRequest(r)
			if err != nil {
				c.Close() // the readiness check
				continue
			}
			req.Body.Close()
			io.WriteString(c, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: lines\r\n\r\nbye\n")
			c.(*net.TCPConn).CloseWrite()
			b, _ := io.ReadAll(r)
			heard <- string(b)
			c.Close()
		}
	}()
	w := newWorld(t, l)
	w.wake()
	c := upgrade(t, w.front)
	c.hear("bye\n")
	time.Sleep(100 * time.Millisecond)
	c.say("late data")
	check(t, c.Conn.(*net.TCPConn).CloseWrite())
	if s := <-heard; s != "late data" {
		t.Errorf("the app heard %q", s)
	}
}
