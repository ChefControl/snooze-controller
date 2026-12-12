package access

import (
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
		if got := PresentedKey(r); got != c.want {
			t.Errorf("%s: %q -> %q, want %q", c.hdr, c.val, got, c.want)
		}
	}
}
