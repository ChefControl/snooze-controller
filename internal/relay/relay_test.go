package relay

import (
	"context"
	"io"
	"log"
	"os"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"snooze/controller/internal/api"
)

func TestMain(m *testing.M) {
	log.SetOutput(io.Discard)
	os.Exit(m.Run())
}

func node(name, zone, state string, annos map[string]string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Annotations: annos,
		Labels: map[string]string{api.LabelZone: zone, api.LabelState: state}}}
}

type radio struct {
	mu   sync.Mutex
	sent map[string]int
}

func (r *radio) send(mac string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sent[mac]++
	return nil
}

func (r *radio) take() map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.sent
	r.sent = map[string]int{}
	return s
}

func start(ctx context.Context, cs *fake.Clientset, self string) *radio {
	r := &radio{sent: map[string]int{}}
	go New(Config{Node: self, Namespace: "snooze-system", ResendEvery: 5 * time.Second, ReportEvery: 10 * time.Second,
		Check: 500 * time.Millisecond, Send: r.send}, cs).Run(ctx)
	return r
}

func TestWakesItsOwnZoneOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		cs := fake.NewSimpleClientset(node("pi-a", "site-a", "", nil), node("pi-b", "site-b", "", nil),
			node("hand", "site-a", api.StateWaking, map[string]string{api.AnnoMAC: "hand", api.AnnoFoundMAC: "found"}),
			node("found", "site-a", api.StateWaking, map[string]string{api.AnnoFoundMAC: "lookup"}),
			node("asleep", "site-a", api.StateSnoozing, map[string]string{api.AnnoMAC: "asleep"}),
			node("far", "site-b", api.StateWaking, map[string]string{api.AnnoMAC: "far"}),
			node("nowhere", "", api.StateWaking, map[string]string{api.AnnoMAC: "nowhere"}))
		a, b := start(ctx, cs, "pi-a"), start(ctx, cs, "pi-b")
		time.Sleep(14 * time.Second) // signals at 0.5, 5.5 and 10.5 s
		if got := a.take(); len(got) != 2 || got["hand"] != 3 || got["lookup"] != 3 {
			t.Errorf("site A sent %v", got)
		}
		if got := b.take(); len(got) != 1 || got["far"] != 3 {
			t.Errorf("site B sent %v", got)
		}
		// It stops once the controller says the machine is awake.
		n, _ := cs.CoreV1().Nodes().Get(ctx, "hand", metav1.GetOptions{})
		n.Labels[api.LabelState] = api.StateAwake
		if _, err := cs.CoreV1().Nodes().Update(ctx, n, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		a.take()
		time.Sleep(20 * time.Second)
		if got := a.take(); got["hand"] != 0 || got["lookup"] != 4 {
			t.Errorf("after a wake, site A sent %v", got)
		}
	})
}

func TestReports(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		cs := fake.NewSimpleClientset(node("pi-a", "site-a", "", nil),
			node("gpu", "site-a", api.StateWaking, map[string]string{api.AnnoMAC: "gpu"}))
		cut := false
		var mu sync.Mutex
		cs.PrependReactor("*", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
			mu.Lock()
			defer mu.Unlock()
			if cut {
				return true, nil, context.DeadlineExceeded
			}
			return false, nil, nil
		})
		r := start(ctx, cs, "pi-a")
		time.Sleep(25 * time.Second)
		l, err := cs.CoordinationV1().Leases("snooze-system").Get(ctx, "snooze-relay-pi-a", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if age := time.Since(l.Spec.RenewTime.Time); age > 10*time.Second || *l.Spec.HolderIdentity != "pi-a" || l.Labels[api.LabelRelay] == "" {
			t.Errorf("lease renewed %s ago: %+v", age, l)
		}

		// Cut off from the cluster, it can't know that the machine is still waking, so it stops.
		mu.Lock()
		cut = true
		mu.Unlock()
		time.Sleep(Alive + 5*time.Second)
		r.take()
		time.Sleep(time.Minute)
		if got := r.take(); len(got) != 0 {
			t.Errorf("sent %v while cut off", got)
		}
	})
}
