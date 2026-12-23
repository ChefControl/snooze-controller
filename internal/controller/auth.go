package controller

import (
	"net/http"
	"net/url"
	"strings"
)

// ServeAuth is Traefik's ForwardAuth target. It always answers at once: Traefik's Retry does the
// waiting. It only notes the activity; the next pass, which starts right away if the machine is
// asleep, turns it into a wake request.
func (c *Controller) ServeAuth(w http.ResponseWriter, r *http.Request) {
	path := r.Header.Get("X-Forwarded-Uri")
	if u, err := url.Parse(path); err == nil {
		path = u.Path
	}
	noWake := false
	for _, p := range c.cfg.NoWakePaths {
		if path == p || strings.HasPrefix(path, strings.TrimSuffix(p, "/")+"/") {
			noWake = true
		}
	}
	c.mu.Lock()
	m := c.memFor(r.URL.Query().Get("node"))
	awake := m.State == Awake
	if !noWake {
		m.LastTraffic = c.now()
	}
	c.mu.Unlock()

	if noWake && !awake {
		http.Error(w, "asleep", http.StatusServiceUnavailable)
		return
	}
	if !noWake && !awake {
		c.wakeLoop()
	}
	w.WriteHeader(http.StatusOK)
}
