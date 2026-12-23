package controller

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
)

func (c *Controller) ServeMetrics(w http.ResponseWriter, r *http.Request) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, m := range []struct {
		name string
		n    int
	}{
		{"snooze_snoozes_total", c.snoozes},
		{"snooze_wakes_total", c.wakes},
		{"snooze_wake_failures_total", c.wakeFailures},
		{"snooze_recoveries_total", c.recoveries},
		{"snooze_repairs_total", c.repairs},
	} {
		fmt.Fprintf(w, "# TYPE %s counter\n%s %d\n", m.name, m.name, m.n)
	}
	var state, requests, problems []string
	for n, m := range c.mem {
		for _, s := range []State{Awake, Snoozing, Waking} {
			v := 0
			if m.State == s {
				v = 1
			}
			state = append(state, fmt.Sprintf("snooze_state{node=%q,state=%q} %d", n, s, v))
		}
		requests = append(requests, fmt.Sprintf("snooze_wake_requests{node=%q} %d", n, m.Requests))
		for reason := range m.Problems {
			problems = append(problems, fmt.Sprintf("snooze_problem{node=%q,reason=%q} 1", n, reason))
		}
	}
	for policy := range c.policyProblems {
		problems = append(problems, fmt.Sprintf("snooze_problem{policy=%q,reason=\"PolicyProblem\"} 1", policy))
	}
	for _, g := range []struct {
		name  string
		lines []string
	}{{"snooze_state", state}, {"snooze_wake_requests", requests}, {"snooze_problem", problems}} {
		fmt.Fprintf(w, "# TYPE %s gauge\n", g.name)
		slices.Sort(g.lines)
		if len(g.lines) > 0 {
			fmt.Fprintln(w, strings.Join(g.lines, "\n"))
		}
	}
}
