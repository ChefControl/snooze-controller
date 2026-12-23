package test

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"snooze/controller/internal/api"
)

// Two sites, one relay in each, and a third site without one.
func TestRelaysInSeveralZones(t *testing.T) {
	install(t)
	_, c := clients(t, admin)
	newNode(t, "always-on-a", "site-a", nil)
	newNode(t, "always-on-b", "site-b", nil)
	a := newMachine(t, "gpu-a", "site-a", "02:00:00:00:00:0a")
	b := newMachine(t, "gpu-b", "site-b", "02:00:00:00:00:0b")
	lost := newMachine(t, "gpu-c", "site-c", "02:00:00:00:00:0c")
	all := func(mac string) { a.signal(mac); b.signal(mac); lost.signal(mac) }
	var fromB []string
	startRelay(t, "always-on-a", all)
	stopB := startRelay(t, "always-on-b", func(mac string) { fromB = append(fromB, mac); all(mac) })
	startController(t)

	eventually(t, "both machines with a relay sleep", func() bool { return a.isAsleep() && b.isAsleep() })
	if lost.isAsleep() {
		t.Fatal("the machine without a relay sleeps, and nothing could wake it")
	}
	if mac := b.node().Annotations[api.AnnoFoundMAC]; mac != b.mac {
		t.Errorf("found-mac %q, want %q", mac, b.mac)
	}

	r, err := c.CreateRequest(ctx, api.NewRequest(b.name, api.Because{Manual: "maintenance"}))
	check(t, err)
	eventually(t, "the machine at site B wakes", func() bool { return b.state() == api.StateAwake && must(t, c, r.Name).Status.Phase == api.Ready })
	if signals, _ := a.counts(); !a.isAsleep() || signals > 0 {
		t.Error("the machine at site A was woken too")
	}
	stopB()
	for _, mac := range fromB {
		if mac != b.mac {
			t.Errorf("the relay at site B signalled %s", mac)
		}
	}

	// Nothing happens to the machine at site C, but its request says why.
	lost.set(true)
	r, err = c.CreateRequest(ctx, api.NewRequest(lost.name, api.Because{Manual: "maintenance"}))
	check(t, err)
	eventually(t, "the request for site C explains itself", func() bool {
		s := must(t, c, r.Name).Status
		return s.Phase == api.Waiting && s.Message == "no relay in zone site-c"
	})
	for _, r := range list(t, c) {
		check(t, c.Dynamic.Resource(api.WakeRequests).Delete(ctx, r.Name, metav1.DeleteOptions{}))
	}
}

func list(t *testing.T, c api.Client) []api.WakeRequest {
	t.Helper()
	l, err := c.ListRequests(ctx)
	check(t, err)
	return l
}
