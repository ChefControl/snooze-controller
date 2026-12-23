package controller

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"snooze/controller/internal/api"
)

const (
	annoReminded  = "snooze/reminded"
	remindEvery   = 24 * time.Hour
	activeResolve = time.Minute // status.lastActive is rewritten at most this often
)

// syncRequests makes the wake requests of one machine match the truth. It ends the ones whose reason
// is gone and creates the ones that are missing, so there is nothing to renew and a restart loses
// nothing. It returns the requests that are left.
func (c *Controller) syncRequests(ctx context.Context, n *corev1.Node, existing []api.WakeRequest, reasons map[string]api.Because, ended func(*api.WakeRequest) string) ([]api.WakeRequest, error) {
	var live []api.WakeRequest
	have := map[string]bool{}
	for i := range existing {
		r := &existing[i]
		if why := ended(r); why != "" {
			if err := c.api.DeleteRequest(ctx, r); err != nil && !apierrors.IsNotFound(err) {
				return nil, fmt.Errorf("end wake request %s: %w", r.Name, err)
			}
			logf("%s: ended wake request %s (%s): %s", n.Name, r.Name, r.Spec.Because, why)
			continue
		}
		have[r.Name] = true
		live = append(live, *r)
	}
	for name, b := range reasons {
		if have[name] {
			continue
		}
		r, err := c.api.CreateRequest(ctx, api.NewRequest(n.Name, b))
		if err != nil {
			return nil, fmt.Errorf("create wake request %s: %w", name, err)
		}
		logf("%s: created wake request %s (%s)", n.Name, r.Name, b)
		live = append(live, *r)
	}
	return live, nil
}

// manualEnded says why a manual request is over; empty while it isn't.
func manualEnded(r *api.WakeRequest, now time.Time) string {
	if u := r.Spec.Until; u != nil && !now.Before(u.Time) {
		return "its end time has passed"
	}
	return ""
}

// setStatus writes what the request is waiting for, only when that changed.
func (c *Controller) setStatus(ctx context.Context, r *api.WakeRequest, phase api.Phase, msg string, now time.Time) error {
	s := api.WakeRequestStatus{Phase: phase, Message: msg}
	changed := r.Status.Phase != phase || r.Status.Message != msg
	// Traffic is reported by whoever carries it.
	if r.Spec.Because.Service == "" && (r.Status.LastActive == nil || now.Sub(r.Status.LastActive.Time) >= activeResolve) {
		s.LastActive = &metav1.Time{Time: now}
		changed = true
	}
	if !changed {
		return nil
	}
	if err := c.api.PatchStatus(ctx, r.Name, s); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("status of wake request %s: %w", r.Name, err)
	}
	return nil
}

// remind warns once a day about a request that is still there: a forgotten manual one, or a job or
// probe that is stuck. Snooze never ends those by itself. Traffic ends when it goes quiet.
func (c *Controller) remind(ctx context.Context, n *corev1.Node, r *api.WakeRequest, now time.Time) {
	last := r.CreationTimestamp.Time
	if t, err := time.Parse(time.RFC3339, r.Annotations[annoReminded]); err == nil {
		last = t
	}
	if r.Spec.Because.Service != "" || now.Sub(last) < remindEvery {
		return
	}
	if err := c.api.AnnotateRequest(ctx, r.Name, annoReminded, now.UTC().Format(time.RFC3339)); err != nil {
		logf("%s: %v", r.Name, err)
		return
	}
	c.kube.Event(ctx, n, corev1.EventTypeWarning, "StillAwake", fmt.Sprintf(
		"Kept awake since %s by wake request %s (%s)", r.CreationTimestamp.UTC().Format("2006-01-02 15:04 MST"), r.Name, r.Spec.Because))
}

// busyEnded says why a pod's busy request is over; empty while it isn't. A machine that isn't awake
// can't be asked, so its request stays until the pod can answer again.
func busyEnded(key string, state State, answering bool, busy map[string]bool, qs []question) string {
	if state != Awake || !answering {
		return ""
	}
	asked := false
	for _, q := range qs {
		asked = asked || q.name == key
	}
	if !asked {
		return "the pod isn't running, or no policy asks it any more"
	}
	if b, known := busy[key]; known && !b {
		return "the pod says it is idle"
	}
	return ""
}

// phase says where a request stands, given what its machine is doing after this pass.
func phase(o Observation, state State) (api.Phase, string) {
	switch {
	case state != Awake && o.NoRelay:
		return api.Waiting, o.CannotWake
	case state == Snoozing && o.CannotWake != "":
		return api.Failed, o.CannotWake
	case state == Waking:
		return api.Waking, "waking the machine"
	case state == Snoozing && o.Now.Before(o.RetryAt):
		return api.Waiting, "the last wake failed; trying again at " + o.RetryAt.UTC().Format("15:04 MST")
	case state == Snoozing:
		return api.Waiting, "the machine is asleep"
	case !o.Answering:
		return api.Waiting, "the machine isn't answering"
	}
	return api.Ready, "the machine is awake"
}
