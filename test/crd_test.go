package test

import (
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"snooze/controller/internal/api"
)

func TestWakeRequestValidation(t *testing.T) {
	_, c := clients(t, admin)
	until := metav1.NewTime(time.Now().Add(time.Hour))
	for _, tc := range []struct {
		name string
		spec api.WakeRequestSpec
		want string // part of the error; empty: accepted
	}{
		{"manual", api.WakeRequestSpec{Node: "n", Because: api.Because{Manual: "maintenance"}}, ""},
		{"manual-until", api.WakeRequestSpec{Node: "n", Because: api.Because{Manual: "maintenance"}, Until: &until}, ""},
		{"job", api.WakeRequestSpec{Node: "n", Because: api.Because{Job: "apps/backup"}}, ""},
		{"no-node", api.WakeRequestSpec{Because: api.Because{Manual: "x"}}, "spec.node"},
		{"no-reason", api.WakeRequestSpec{Node: "n"}, "spec.because"},
		{"two-reasons", api.WakeRequestSpec{Node: "n", Because: api.Because{Manual: "x", Job: "a/b"}}, "spec.because"},
		{"no-namespace", api.WakeRequestSpec{Node: "n", Because: api.Because{Pod: "x"}}, "spec.because.pod"},
		{"job-until", api.WakeRequestSpec{Node: "n", Because: api.Because{Job: "a/b"}, Until: &until}, "only a manual request"},
	} {
		r := api.NewRequest(tc.spec.Node, tc.spec.Because)
		r.Name, r.Spec = "validation-"+tc.name, tc.spec
		_, err := c.CreateRequest(ctx, r)
		switch {
		case tc.want == "" && err != nil:
			t.Errorf("%s: refused: %v", tc.name, err)
		case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
			t.Errorf("%s: got %v, want an error about %q", tc.name, err, tc.want)
		}
		if err == nil {
			defer c.DeleteRequest(ctx, must(t, c, r.Name))
		}
	}

	// The machine and the reason are fixed; the end time isn't.
	patch := func(body string) error {
		_, err := c.Dynamic.Resource(api.WakeRequests).Patch(ctx, "validation-manual", types.MergePatchType, []byte(body), metav1.PatchOptions{})
		return err
	}
	if err := patch(`{"spec":{"node":"other"}}`); err == nil {
		t.Error("the machine could be changed")
	}
	check(t, patch(`{"spec":{"until":"2030-01-01T00:00:00Z"}}`))

	// Two writers of the status don't overwrite each other.
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	check(t, c.PatchStatus(ctx, "validation-manual", api.WakeRequestStatus{LastActive: &now}))
	check(t, c.PatchStatus(ctx, "validation-manual", api.WakeRequestStatus{Phase: api.Ready, Message: "awake"}))
	if s := must(t, c, "validation-manual").Status; s.Phase != api.Ready || s.LastActive == nil || !s.LastActive.Equal(&now) {
		t.Errorf("status after two writers: %+v", s)
	}
}

func must(t *testing.T, c api.Client, name string) *api.WakeRequest {
	t.Helper()
	u, err := c.Dynamic.Resource(api.WakeRequests).Get(ctx, name, metav1.GetOptions{})
	check(t, err)
	r, err := api.From[api.WakeRequest](u)
	check(t, err)
	return r
}
