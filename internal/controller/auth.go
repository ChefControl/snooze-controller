package controller

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"snooze/controller/internal/access"
	"snooze/controller/internal/wol"
)

// ServeAuth is Traefik's ForwardAuth target. It always answers at once: Traefik's Retry does the waiting.
func (c *Controller) ServeAuth(w http.ResponseWriter, r *http.Request) {
	node := r.URL.Query().Get("node")
	path := r.Header.Get("X-Forwarded-Uri")
	if u, err := url.Parse(path); err == nil {
		path = u.Path
	}
	// The key comes first: a refused request never counts as activity and never wakes a node.
	if !c.checkKey(w, r, path) {
		return
	}
	noWake := false
	for _, p := range c.cfg.NoWakePaths {
		if path == p || strings.HasPrefix(path, strings.TrimSuffix(p, "/")+"/") {
			noWake = true
		}
	}
	c.mu.Lock()
	m := c.memFor(node)
	state, mac := m.State, m.MAC
	now := time.Now()
	if !noWake {
		m.LastActivity = now
		if state != Awake {
			m.WakeAt = now
		}
	}
	sendNow := !noWake && state == Snoozing && now.Sub(m.LastPacket) > time.Second
	if sendNow {
		m.LastPacket = now
	}
	c.mu.Unlock()

	if noWake && state != Awake {
		http.Error(w, "asleep", http.StatusServiceUnavailable)
		return
	}
	if sendNow && mac != "" {
		if err := wol.Send(mac, c.cfg.Broadcasts); err != nil {
			logf("%s: wake packet: %v", node, err)
		}
	}
	if !noWake && state != Awake {
		select {
		case c.kick <- struct{}{}:
		default:
		}
	}
	w.WriteHeader(http.StatusOK)
}

func (c *Controller) ServeMetrics(w http.ResponseWriter, r *http.Request) {
	c.mu.Lock()
	defer c.mu.Unlock()
	fmt.Fprintf(w, "# TYPE snooze_snoozes_total counter\nsnooze_snoozes_total %d\n", c.snoozes)
	fmt.Fprintf(w, "# TYPE snooze_wakes_total counter\nsnooze_wakes_total %d\n", c.wakes)
	fmt.Fprintf(w, "# TYPE snooze_wake_failures_total counter\nsnooze_wake_failures_total %d\n", c.wakeFailures)
	fmt.Fprintf(w, "# TYPE snooze_recoveries_total counter\nsnooze_recoveries_total %d\n", c.recoveries)
	fmt.Fprintf(w, "# TYPE snooze_repairs_total counter\nsnooze_repairs_total %d\n", c.repairs)
	if c.keys != nil {
		fmt.Fprintf(w, "# TYPE snooze_auth_requests_total counter\n")
		for k, n := range c.authCounts {
			fmt.Fprintf(w, "snooze_auth_requests_total{key=%q,result=%q} %d\n", k.key, k.result, n)
		}
	}
	fmt.Fprintf(w, "# TYPE snooze_state gauge\n")
	for n, m := range c.mem {
		for _, s := range []State{Awake, Snoozing, Waking} {
			v := 0
			if m.State == s {
				v = 1
			}
			fmt.Fprintf(w, "snooze_state{node=%q,state=%q} %d\n", n, s, v)
		}
	}
}

// Auth results, as counted in snooze_auth_requests_total.
const (
	authAccepted = "accepted"
	authMissing  = "missing"
	authUnknown  = "unknown"
)

type authCount struct{ key, result string }

// checkKey decides whether r may go on. It counts the result, logs refusals (and, in log mode,
// requests that would be refused) with the caller's address, path and user agent, never the key,
// and answers 401 when enforcing. It reports whether the caller should carry on.
func (c *Controller) checkKey(w http.ResponseWriter, r *http.Request, path string) bool {
	if c.keys == nil {
		return true
	}
	name, ok := c.keys.Match(access.PresentedKey(r))
	result := authAccepted
	switch {
	case ok:
	case access.PresentedKey(r) == "":
		result = authMissing
	default:
		result = authUnknown
	}
	c.mu.Lock()
	if c.authCounts == nil {
		c.authCounts = map[authCount]int{}
	}
	c.authCounts[authCount{name, result}]++
	c.mu.Unlock()
	if ok {
		return true
	}
	enforce := c.cfg.AuthMode == authEnforce
	verb := "refused"
	if !enforce {
		verb = "would refuse"
	}
	logf("%s %s %q from %s (user agent %q): %s key", verb, r.Header.Get("X-Forwarded-Method"), path,
		r.Header.Get("X-Forwarded-For"), r.Header.Get("User-Agent"), result)
	if !enforce {
		return true
	}
	w.Header().Set("WWW-Authenticate", `Bearer realm="snooze"`)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusUnauthorized)
	w.Write([]byte(`{"type":"error","error":{"type":"authentication_error","message":"missing or invalid API key"}}` + "\n"))
	return false
}
