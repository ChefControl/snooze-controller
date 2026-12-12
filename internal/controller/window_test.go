package controller

import (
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
