package main

import (
	"bufio"
	"strings"
	"testing"
	"time"
)

func TestInWindow(t *testing.T) {
	loc, _ := time.LoadLocation("America/New_York")
	at := func(h, m int) time.Time { return time.Date(2026, 12, 12, h, m, 0, 0, loc) }
	cases := []struct {
		spec string
		t    time.Time
		want bool
	}{
		{"08:00-12:00", at(9, 0), true},
		{"08:00-12:00", at(12, 0), false},
		{"08:00-12:00", at(7, 59), false},
		{"22:00-02:00", at(23, 30), true},
		{"22:00-02:00", at(1, 59), true},
		{"22:00-02:00", at(2, 0), false},
		{"22:00-02:00", at(12, 0), false},
		{"", at(9, 0), false},
	}
	for _, c := range cases {
		got, err := InWindow(c.spec, c.t.UTC(), loc)
		if err != nil || got != c.want {
			t.Errorf("InWindow(%q, %v) = %v, %v; want %v", c.spec, c.t, got, err, c.want)
		}
	}
	if _, err := InWindow("8-12", at(9, 0), loc); err == nil {
		t.Error("want error for bad spec")
	}
}

func TestParseOpenConnections(t *testing.T) {
	in := `# HELP traefik_open_connections How many open connections exist
traefik_open_connections{entrypoint="snooze",protocol="TCP"} 2
traefik_open_connections{entrypoint="web",protocol="TCP"} 5
traefik_open_connections{entrypoint="snooze",protocol="UDP"} 1
`
	n, err := parseOpenConnections(bufio.NewScanner(strings.NewReader(in)), "snooze")
	if err != nil || n != 3 {
		t.Fatalf("got %d, %v; want 3", n, err)
	}
	n, err = parseOpenConnections(bufio.NewScanner(strings.NewReader("")), "snooze")
	if err != nil || n != 0 {
		t.Fatalf("empty: got %d, %v", n, err)
	}
}
