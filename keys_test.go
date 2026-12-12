package main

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
)

// secretDir lays files out the way the kubelet mounts a Secret: the real files in a hidden
// timestamped directory, "..data" pointing at it, and one symlink per key through "..data".
func secretDir(t *testing.T, keys map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	ts := filepath.Join(dir, "..2026_12_12_00_00_00.000000001")
	if err := os.Mkdir(ts, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, v := range keys {
		if err := os.WriteFile(filepath.Join(ts, name), []byte(v), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(filepath.Join("..data", name), filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(filepath.Base(ts), filepath.Join(dir, "..data")); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestKeyStore(t *testing.T) {
	dir := secretDir(t, map[string]string{"webui": "key-one\n", "cli": "key-two", "empty": "  \n"})
	k := NewKeyStore(dir)
	if k.err != nil {
		t.Fatal(k.err)
	}
	if got := strings.Join(k.Names(), ","); got != "cli,webui" {
		t.Fatalf("names = %q, want cli,webui (hidden entries and empty keys skipped)", got)
	}
	for presented, want := range map[string]string{"key-one": "webui", "key-two": "cli", "key-thre": "", "": "", "key-one\n": ""} {
		name, ok := k.Match(presented)
		if name != want || ok != (want != "") {
			t.Errorf("Match(%q) = %q, %v; want %q", presented, name, ok, want)
		}
	}

	// Revoking a key in the Secret takes effect at the next reload, without a restart.
	os.Remove(filepath.Join(dir, "webui"))
	k.loaded = time.Time{}
	if _, ok := k.Match("key-one"); ok {
		t.Error("a removed key still matches after reload")
	}
	if name, _ := k.Match("key-two"); name != "cli" {
		t.Error("the other key stopped matching")
	}

	// A directory that goes missing keeps the last good keys.
	os.RemoveAll(dir)
	k.loaded = time.Time{}
	if name, _ := k.Match("key-two"); name != "cli" {
		t.Error("keys lost when the directory became unreadable")
	}
}

func TestPresentedKey(t *testing.T) {
	cases := []struct {
		hdr, val, want string
	}{
		{"Authorization", "Bearer abc", "abc"},
		{"Authorization", "bearer  abc ", "abc"},
		{"Authorization", "Basic abc", ""},
		{"X-Api-Key", "abc", "abc"},
		{"x-api-key", " abc", "abc"},
		{"", "", ""},
	}
	for _, c := range cases {
		r := httptest.NewRequest("GET", "/auth", nil)
		if c.hdr != "" {
			r.Header.Set(c.hdr, c.val)
		}
		if got := presentedKey(r); got != c.want {
			t.Errorf("%s: %q -> %q, want %q", c.hdr, c.val, got, c.want)
		}
	}
}

// A request without a valid key must not wake a sleeping node or count as activity.
func TestServeAuthKeys(t *testing.T) {
	var logs bytes.Buffer
	log.SetOutput(&logs)
	defer log.SetOutput(os.Stderr)

	dir := secretDir(t, map[string]string{"webui": "s3cret-key"})
	newC := func(mode string) (*Controller, *nodeMem) {
		c := &Controller{
			cfg:  Config{NoWakePaths: []string{"/healthz", "/v1/models"}, AuthMode: mode},
			mem:  map[string]*nodeMem{},
			kick: make(chan struct{}, 1),
			keys: NewKeyStore(dir),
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
