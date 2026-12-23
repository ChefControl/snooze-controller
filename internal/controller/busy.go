package controller

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"snooze/controller/internal/api"
)

const probeTimeout = 5 * time.Second

// busyKey is one question: a pod can be covered by more than one policy.
type busyKey struct {
	pod types.UID
	url string
}

// busyAnswer is the last answer to it. The answers live in memory only: after a restart each pod is
// asked again long before its machine could go to sleep.
type busyAnswer struct {
	at     time.Time
	asking bool
	known  bool // it was asked at least once
	busy   bool
	msg    string // why it counts as busy without having said so
}

type question struct {
	busyKey
	name     string // namespace/name of the pod
	interval time.Duration
}

// questions lists what to ask the pods of one machine. A pod that isn't running has no work to protect.
func questions(policies []api.WakePolicy, pods []corev1.Pod) []question {
	var out []question
	for i := range pods {
		p := &pods[i]
		if !running(p) {
			continue
		}
		for j := range policies {
			b := policies[j].Spec.BusyProbe
			if b == nil || !policies[j].Covers(p.Namespace, p.Labels) {
				continue
			}
			url := "http://" + net.JoinHostPort(p.Status.PodIP, strconv.Itoa(b.Port)) + b.Path
			out = append(out, question{busyKey{p.UID, url}, p.Namespace + "/" + p.Name, max(b.Interval.Duration, time.Second)})
		}
	}
	return out
}

// running: at least one of its containers is. A pod that is shutting down may still be finishing work.
func running(p *corev1.Pod) bool {
	if p.Status.Phase != corev1.PodRunning || p.Status.PodIP == "" {
		return false
	}
	for _, s := range p.Status.ContainerStatuses {
		if s.State.Running != nil {
			return true
		}
	}
	return false
}

// askDue asks the questions that are due, in the background, so a stuck app never delays a pass.
func (c *Controller) askDue(ctx context.Context, qs []question) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, q := range qs {
		a := c.answers[q.busyKey]
		if a.asking || a.known && c.now().Sub(a.at) < q.interval {
			continue
		}
		a.asking = true
		c.answers[q.busyKey] = a
		c.asking.Go(func() { c.ask(ctx, q) })
	}
}

// askNow asks all of them and waits for the answers. It is the last check before a machine sleeps.
func (c *Controller) askNow(ctx context.Context, qs []question) {
	var wg sync.WaitGroup
	for _, q := range qs {
		wg.Go(func() { c.ask(ctx, q) })
	}
	wg.Wait()
}

func (c *Controller) ask(ctx context.Context, q question) {
	start := c.now()
	busy, msg := c.askBusy(ctx, q.url)
	c.mu.Lock()
	defer c.mu.Unlock()
	if old := c.answers[q.busyKey]; old.known && old.at.After(start) {
		return // a later question was answered first
	}
	c.answers[q.busyKey] = busyAnswer{at: start, known: true, busy: busy, msg: msg}
	if ctx.Err() == nil && busy {
		c.wakeLoop()
	}
}

// askBusy: 200 is busy and 204 is idle. Anything else, or no answer, counts as busy: work must never
// be frozen because a probe is broken.
func askBusy(ctx context.Context, url string) (busy bool, problem string) {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return true, "has a bad address"
	}
	req.Header.Set("User-Agent", "snooze-busy-probe")
	resp, err := busyClient.Do(req)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return true, fmt.Sprintf("gave no answer within %s", probeTimeout)
		}
		return true, "could not be reached"
	}
	io.CopyN(io.Discard, resp.Body, 4096)
	resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
		return true, ""
	case http.StatusNoContent:
		return false, ""
	}
	return true, fmt.Sprintf("answered %d instead of 200 (busy) or 204 (idle)", resp.StatusCode)
}

// busyClient opens a new connection each time, because one from before a sleep would be dead. It
// doesn't follow redirects, so a pod can't point the controller somewhere else.
var busyClient = &http.Client{
	Transport:     &http.Transport{DisableKeepAlives: true},
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

// busy sums up the answers per pod: true if it is busy, false if it is idle. A pod whose answer isn't
// known yet is left out. It also says which probes don't work, and since when all answers are known.
func (c *Controller) busy(qs []question) (pods map[string]bool, problems []string, since time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	pods, since = map[string]bool{}, c.now()
	open := map[string]bool{}
	for _, q := range qs {
		a := c.answers[q.busyKey]
		if a.at.Before(since) {
			since = a.at
		}
		if !a.known {
			open[q.name] = true
			continue
		}
		pods[q.name] = pods[q.name] || a.busy
		if a.msg != "" {
			problems = append(problems, fmt.Sprintf("the busy probe of pod %s %s; it counts as busy", q.name, a.msg))
		}
	}
	for name := range open {
		if !pods[name] {
			delete(pods, name)
		}
	}
	return pods, problems, since
}

// keepAnswers forgets the answers to questions that nobody asks any more.
func (c *Controller) keepAnswers(asked map[busyKey]bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for k := range c.answers {
		if !asked[k] {
			delete(c.answers, k)
		}
	}
}
