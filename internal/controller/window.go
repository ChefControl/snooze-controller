package controller

import (
	"fmt"
	"strings"
	"time"
)

// InWindow reports whether now falls in a daily "HH:MM-HH:MM" window, read in loc.
// A window may cross midnight ("22:00-02:00"). An empty spec is never in the window.
func InWindow(spec string, now time.Time, loc *time.Location) (bool, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return false, nil
	}
	parts := strings.Split(spec, "-")
	if len(parts) != 2 {
		return false, fmt.Errorf("stay-awake %q: want HH:MM-HH:MM", spec)
	}
	start, err := minutes(parts[0])
	if err != nil {
		return false, err
	}
	end, err := minutes(parts[1])
	if err != nil {
		return false, err
	}
	local := now.In(loc)
	m := local.Hour()*60 + local.Minute()
	if start == end {
		return true, nil // all day
	}
	if start < end {
		return m >= start && m < end, nil
	}
	return m >= start || m < end, nil
}

func minutes(s string) (int, error) {
	t, err := time.Parse("15:04", strings.TrimSpace(s))
	if err != nil {
		return 0, fmt.Errorf("stay-awake time %q: %w", s, err)
	}
	return t.Hour()*60 + t.Minute(), nil
}
