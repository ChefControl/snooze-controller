package controller

import (
	"bytes"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"snooze/controller/internal/access"
)

// A request without a valid key must not wake a sleeping node or count as activity.
func TestServeAuthKeys(t *testing.T) {
	var logs bytes.Buffer
	log.SetOutput(&logs)
	defer log.SetOutput(os.Stderr)

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "webui"), []byte("s3cret-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	newC := func(mode string) (*Controller, *nodeMem) {
		c := &Controller{
			cfg:  Config{NoWakePaths: []string{"/healthz", "/v1/models"}, AuthMode: mode},
			mem:  map[string]*nodeMem{},
			kick: make(chan struct{}, 1),
			keys: access.NewKeyStore(dir),
		}
		past := time.Now().Add(-time.Hour)
		m := &nodeMem{State: Snoozing, LastActivity: past} // no MAC: no real wake packet in tests
		c.mem["pc"] = m
		return c, m
	}
	call := func(c *Controller, uri, hdr, val string) int {
		r := httptest.NewRequest("GET", "/auth?node=pc", nil)
		r.Header.Set("X-Forwarded-Uri", uri)
		r.Header.Set("X-Forwarded-For", "192.0.2.7")
		if hdr != "" {
			r.Header.Set(hdr, val)
		}
		w := httptest.NewRecorder()
		c.ServeAuth(w, r)
		return w.Code
	}
	kicked := func(c *Controller) bool {
		select {
		case <-c.kick:
			return true
		default:
			return false
		}
	}

	c, m := newC(authEnforce)
	before := m.LastActivity
	for _, tc := range []struct{ uri, hdr, val string }{
		{"/v1/chat/completions", "", ""},
		{"/v1/chat/completions", "Authorization", "Bearer wrong"},
		{"/v1/messages", "X-Api-Key", "wrong"},
		{"/v1/models", "", ""}, // no-wake paths need a key too
	} {
		if code := call(c, tc.uri, tc.hdr, tc.val); code != http.StatusUnauthorized {
			t.Errorf("enforce %s %s: got %d, want 401", tc.uri, tc.hdr, code)
		}
	}
	if !m.LastActivity.Equal(before) || !m.WakeAt.IsZero() || kicked(c) {
		t.Error("a refused request counted as activity or asked for a wake")
	}
	if strings.Contains(logs.String(), "wrong") || strings.Contains(logs.String(), "s3cret") {
		t.Error("a key reached the log")
	}

	if code := call(c, "/v1/chat/completions", "Authorization", "Bearer s3cret-key"); code != http.StatusOK {
		t.Errorf("valid bearer key: got %d", code)
	}
	if m.WakeAt.IsZero() || !kicked(c) {
		t.Error("a valid request did not ask for a wake")
	}
	if code := call(c, "/v1/messages", "X-Api-Key", "s3cret-key"); code != http.StatusOK {
		t.Errorf("valid x-api-key: got %d", code)
	}
	if n := c.authCounts[authCount{"webui", authAccepted}]; n != 2 {
		t.Errorf("accepted count for webui = %d, want 2", n)
	}
	if n := c.authCounts[authCount{"", authMissing}]; n != 2 {
		t.Errorf("missing count = %d, want 2", n)
	}

	// Log mode lets the request through (and so wakes the node) but logs it.
	c, m = newC(authLog)
	logs.Reset()
	if code := call(c, "/v1/chat/completions", "", ""); code != http.StatusOK {
		t.Errorf("log mode: got %d, want 200", code)
	}
	if m.WakeAt.IsZero() || !strings.Contains(logs.String(), "would refuse") {
		t.Error("log mode should let the request wake the node and log it")
	}

	// No key store at all: everything passes, as before keys existed.
	c, _ = newC(authEnforce)
	c.keys = nil
	if code := call(c, "/v1/chat/completions", "", ""); code != http.StatusOK {
		t.Errorf("no keys configured: got %d, want 200", code)
	}
}
