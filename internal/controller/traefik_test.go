package controller

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func noTraefik(t *testing.T) string {
	s := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(s.Close)
	return s.URL
}

func (w *world) auth(uri string) int {
	r := httptest.NewRequest("GET", "/auth?node=gpu", nil)
	r.Header.Set("X-Forwarded-Uri", uri)
	rec := httptest.NewRecorder()
	w.c.ServeAuth(rec, r)
	return rec.Code
}

// Traffic through Traefik wakes the machine with a request, and ends it after the idle time.
func TestTraefikTraffic(t *testing.T) {
	w := newWorld(t)
	w.c.cfg.NoWakePaths = []string{"/v1/models"}
	w.sleep()

	if code := w.auth("/v1/models"); code != http.StatusServiceUnavailable {
		t.Errorf("no-wake path: got %d, want 503", code)
	}
	w.run(5 * time.Second)
	if len(w.requests()) != 0 {
		t.Fatal("a no-wake path made a request")
	}

	if code := w.auth("/v1/chat"); code != http.StatusOK {
		t.Errorf("got %d, want 200", code)
	}
	w.run(5 * time.Second)
	w.want(Waking, "a request arrived")
	w.silent = false
	w.run(10 * time.Second)
	w.want(Awake, "it answers")

	w.restart() // the request itself remembers when the last traffic was
	w.run(18 * time.Minute)
	if len(w.requests()) != 1 {
		t.Fatal("the request ended before the idle time")
	}
	w.run(3 * time.Minute)
	if len(w.requests()) != 0 {
		t.Fatal("the request outlived the idle time")
	}
	w.run(time.Minute)
	w.want(Snoozing, "idle")
}

func TestFailedWakeForTrafficWaitsForTheNextCall(t *testing.T) {
	w := newWorld(t)
	w.sleep()
	w.auth("/")
	w.run(tm.Deadline + 10*time.Second)
	w.want(Snoozing, "it never answered")
	w.run(time.Hour)
	w.want(Snoozing, "nobody called")
	if n := w.events("Waking"); n != 1 {
		t.Errorf("%d wakes for one call", n)
	}
	w.auth("/")
	w.run(5 * time.Second)
	w.want(Waking, "somebody called again")
}
