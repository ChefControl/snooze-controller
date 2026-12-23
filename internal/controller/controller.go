// Package controller keeps a machine awake while at least one wake request names it, and suspends it
// to RAM when none is left. It keeps no state that matters: the wake requests, the snooze/state label,
// snooze/since and the Snooze Job say where each machine is, so a restart continues from there.
package controller

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	"snooze/controller/internal/api"
	"snooze/controller/internal/netcard"
	"snooze/controller/internal/relay"
)

func logf(format string, a ...any) { log.Printf(format, a...) }

// nodeMem is what the controller keeps in memory per machine. Losing it on restart is safe: QuietSince
// and SilentSince start over, which only delays a decision, and warnings may be repeated once.
type nodeMem struct {
	State       State
	Requests    int
	QuietSince  time.Time          // first pass without a wake request; zero while there is one
	SilentSince time.Time          // first pass that found the machine not answering; zero while it answers
	Slept       bool               // found silent since it was suspended
	Problems    map[string]problem // standing warnings, by event reason
}

type problem struct {
	msg    string
	warned time.Time
	seen   bool // on this pass
}

type Controller struct {
	cfg  Config
	kube *Kube
	api  api.Client
	now  func() time.Time
	kick chan struct{}

	started time.Time

	mu      sync.Mutex
	mem     map[string]*nodeMem
	answers map[busyKey]busyAnswer

	asking  sync.WaitGroup // busy probes in the background
	askBusy func(ctx context.Context, url string) (busy bool, problem string)

	policyProblems map[string]problem // by namespace/name

	snoozes, wakes, wakeFailures, recoveries, repairs int
}

func New(cfg Config, cs kubernetes.Interface, dyn dynamic.Interface) *Controller {
	return &Controller{cfg: cfg, kube: &Kube{c: cs, cfg: cfg}, api: api.Client{Dynamic: dyn}, now: time.Now, started: time.Now(),
		mem: map[string]*nodeMem{}, answers: map[busyKey]busyAnswer{}, askBusy: askBusy,
		policyProblems: map[string]problem{}, kick: make(chan struct{}, 1)}
}

func (c *Controller) memFor(node string) *nodeMem {
	m := c.mem[node]
	if m == nil {
		m = &nodeMem{State: Awake, Problems: map[string]problem{}}
		c.mem[node] = m
	}
	return m
}

// wakeLoop starts the next pass right away.
func (c *Controller) wakeLoop() {
	select {
	case c.kick <- struct{}{}:
	default:
	}
}

func (c *Controller) Run(ctx context.Context) {
	go c.watchRequests(ctx)
	t := time.NewTicker(c.cfg.Tick)
	defer t.Stop()
	for {
		c.Pass(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-c.kick:
		}
	}
}

// watchRequests starts a pass as soon as a wake request appears or goes away. Missing one costs a tick.
func (c *Controller) watchRequests(ctx context.Context) {
	for ctx.Err() == nil {
		w, err := c.api.Dynamic.Resource(api.WakeRequests).Watch(ctx, metav1.ListOptions{})
		if err == nil {
			for ev := range w.ResultChan() {
				if ev.Type == "ADDED" || ev.Type == "DELETED" {
					c.wakeLoop()
				}
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(c.cfg.Tick):
		}
	}
}

// facts is what one pass knows beyond a single machine.
type facts struct {
	policies []api.WakePolicy
	jobs     map[string]*batchv1.Job
	relays   map[string]bool // zones with a live relay
	heard    time.Time       // the activator's last report; zero if there is none
	asked    map[busyKey]bool
}

// Pass looks at every machine once and acts on what it finds. The order matters: the machines are read
// first, and for one that is blocked the busy probes are asked before anything else is read. So what
// decides about its sleep is all newer than the block.
func (c *Controller) Pass(ctx context.Context) {
	if err := c.pass(ctx); err != nil && ctx.Err() == nil {
		logf("%v", err)
	}
}

func (c *Controller) pass(ctx context.Context) error {
	nodes, err := c.kube.c.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("list nodes: %w", err)
	}
	f := facts{asked: map[busyKey]bool{}}
	if f.policies, err = c.api.ListPolicies(ctx); err != nil {
		return fmt.Errorf("list wake policies: %w", err)
	}
	if err := c.askBlocked(ctx, nodes.Items, f.policies); err != nil {
		return err
	}
	requests, err := c.api.ListRequests(ctx)
	if err != nil {
		return fmt.Errorf("list wake requests: %w", err)
	}
	if f.jobs, err = c.kube.Jobs(ctx); err != nil {
		return fmt.Errorf("list jobs: %w", err)
	}
	if f.relays, err = c.kube.LiveRelays(ctx, nodes.Items, c.now()); err != nil {
		return fmt.Errorf("list relays: %w", err)
	}
	if f.heard, err = c.kube.ActivatorReport(ctx); err != nil {
		return fmt.Errorf("read the activator's report: %w", err)
	}
	byNode := map[string][]api.WakeRequest{}
	for _, r := range requests {
		byNode[r.Spec.Node] = append(byNode[r.Spec.Node], r)
	}
	known := map[string]bool{}
	for i := range nodes.Items {
		n := &nodes.Items[i]
		if _, managed := n.Labels[api.LabelEnabled]; !managed && !halfway(n) {
			continue
		}
		known[n.Name] = true
		if err := c.reconcile(ctx, n, byNode[n.Name], f); err != nil {
			logf("%s: %v", n.Name, err)
			continue
		}
		c.settleProblems(n.Name)
	}
	c.forget(known)
	c.keepAnswers(f.asked)
	return errors.Join(c.unmanaged(ctx, nodes.Items, requests, known, f), c.syncServices(ctx, f.policies))
}

// askBlocked asks the busy probes of the machines that are about to sleep, and waits for the answers.
func (c *Controller) askBlocked(ctx context.Context, nodes []corev1.Node, policies []api.WakePolicy) error {
	var qs []question
	for i := range nodes {
		if n := &nodes[i]; n.Annotations[api.AnnoBlocked] != "" && stateOf(n) == Awake {
			pods, err := c.kube.PodsOnNode(ctx, n.Name)
			if err != nil {
				return err
			}
			qs = append(qs, questions(policies, pods)...)
		}
	}
	c.askNow(ctx, qs)
	return nil
}

// halfway: a sleep of this machine isn't undone yet. If its label is removed now, it is still looked
// after until it is awake and free again.
func halfway(n *corev1.Node) bool {
	return stateOf(n) != Awake || n.Annotations[api.AnnoBlocked] != "" || maintenanceOn(n)
}

func stateOf(n *corev1.Node) State {
	if s := State(n.Labels[api.LabelState]); s == Snoozing || s == Waking {
		return s
	}
	return Awake
}

// unmanaged answers the requests that name a machine snooze doesn't look after. Only a manual one, or
// traffic for a service there, can last.
func (c *Controller) unmanaged(ctx context.Context, nodes []corev1.Node, requests []api.WakeRequest, known map[string]bool, f facts) error {
	exists := map[string]bool{}
	for _, n := range nodes {
		exists[n.Name] = true
	}
	for i := range requests {
		r := &requests[i]
		if known[r.Spec.Node] {
			continue
		}
		msg := "there is no machine called " + r.Spec.Node
		if exists[r.Spec.Node] {
			msg = fmt.Sprintf("snooze doesn't manage %s: it has no %s label", r.Spec.Node, api.LabelEnabled)
		}
		why, err := manualEnded(r, c.now()), error(nil)
		switch b := r.Spec.Because; {
		case b.Service != "":
			why, err = c.trafficEnded(ctx, r, f)
		case b.Manual == "":
			why = msg
		}
		if err != nil {
			return err
		}
		if why == "" {
			err = c.setStatus(ctx, r, api.Failed, msg, c.now())
		} else if err = c.api.DeleteRequest(ctx, r); apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
			err = nil
		}
		if err != nil {
			return fmt.Errorf("wake request %s: %w", r.Name, err)
		}
	}
	return nil
}

func (c *Controller) reconcile(ctx context.Context, n *corev1.Node, requests []api.WakeRequest, f facts) error {
	now := c.now()
	pods, err := c.kube.PodsOnNode(ctx, n.Name)
	if err != nil {
		return err
	}
	o, err := c.observe(ctx, n, now)
	if err != nil {
		return err
	}
	if requests, err = c.checkReasons(ctx, n, &o, pods, requests, f); err != nil {
		return err
	}
	o.Requested = len(requests) > 0
	if o.Failures > 0 {
		o.RetryAt = retryAt(o, requests)
	}
	// Also with snooze/enabled=false: such a machine is still woken.
	if o.State == Awake && n.Labels[api.LabelEnabled] != "" && o.Answering && !o.JobExists {
		if o.Occupied, err = c.lookupMAC(ctx, n); err != nil {
			return err
		}
	}
	c.wakeable(ctx, n, f.relays, &o)
	if own := slices.IndexFunc(pods, c.isSnooze); own >= 0 {
		o.Occupied = true
		if o.Enabled {
			c.warn(ctx, n, "RunsSnooze", fmt.Sprintf("Never sleeps, because snooze itself runs on it (pod %s): move it to a node that is always on", pods[own].Name))
		}
	}
	if o.State == Awake && o.Enabled && o.Suspends > 0 {
		c.warn(ctx, n, "SuspendFailed", fmt.Sprintf("Told to suspend %d times in a row, but it kept running: look at `systemctl status systemd-suspend` on it. The next try comes after %s without a wake request",
			o.Suspends, max(c.cfg.Timing.Grace, backoff(o.Suspends))))
	}
	c.clocks(n.Name, &o)

	act := Decide(o, c.cfg.Timing)
	if act != None {
		logf("%s: %s -> %s (answering=%v requests=%d job=%v)", n.Name, o.State, act, o.Answering, len(requests), o.JobExists)
	}
	state, err := c.act(ctx, n, pods, o, act, requests)
	c.mu.Lock()
	m := c.memFor(n.Name)
	if state != o.State {
		m.QuietSince = time.Time{} // it gets its full quiet time again
	}
	m.State, m.Requests = state, len(requests)
	c.mu.Unlock()
	if err != nil {
		return err
	}
	for i := range requests {
		p, msg := phase(o, state)
		if err := c.setStatus(ctx, &requests[i], p, msg, now); err != nil {
			return err
		}
		c.remind(ctx, n, &requests[i], now)
	}
	return nil
}

// observe reads what the machine itself shows.
func (c *Controller) observe(ctx context.Context, n *corev1.Node, now time.Time) (Observation, error) {
	o := Observation{Now: now, State: stateOf(n), Enabled: n.Labels[api.LabelEnabled] == "true", Marked: maintenanceOn(n)}
	o.Since, _ = time.Parse(time.RFC3339, n.Annotations[api.AnnoSince])
	o.Failures, _ = strconv.Atoi(n.Annotations[annoFailures])
	o.Suspends, _ = strconv.Atoi(n.Annotations[annoSuspends])
	o.LastSeen, o.Answering = c.kube.Answering(ctx, n, now)
	job, err := c.kube.GetJob(ctx, jobName(n.Name))
	if err != nil {
		return o, err
	}
	if job != nil {
		o.JobExists, o.JobCreated = true, job.CreationTimestamp.Time
	}
	if b := n.Annotations[api.AnnoBlocked]; b != "" {
		at, _ := time.Parse(time.RFC3339, b)
		o.Blocked, o.BlockedFor = true, now.Sub(at)
	}
	return o, nil
}

// checkReasons goes through every reason this machine may have to be awake, and makes its wake
// requests match.
func (c *Controller) checkReasons(ctx context.Context, n *corev1.Node, o *Observation, pods []corev1.Pod, requests []api.WakeRequest, f facts) ([]api.WakeRequest, error) {
	reasons := c.jobReasons(n, o.State, f.jobs, pods)

	// Only a pod on an awake machine can be asked whether it is busy.
	var qs []question
	if o.State == Awake {
		qs = questions(f.policies, pods)
		for _, q := range qs {
			f.asked[q.busyKey] = true
		}
	}
	if o.Answering {
		c.askDue(ctx, qs)
	}
	busy, problems, asked := c.busy(qs)
	for pod, b := range busy {
		if b {
			reasons = append(reasons, api.Because{Pod: pod})
		}
	}
	if len(problems) > 0 {
		slices.Sort(problems)
		c.warn(ctx, n, "BusyProbeFailed", strings.Join(problems, "; "))
	}
	if o.Blocked && asked.Before(o.Now.Add(-o.BlockedFor)) {
		o.BlockedFor = 0 // a pod hasn't answered since the block, so nothing is decided yet
	}

	return c.syncRequests(ctx, n, requests, reasons, func(r *api.WakeRequest) (string, error) {
		switch b := r.Spec.Because; {
		case b.Job != "":
			return c.jobEnded(b.Job, n, f.jobs, pods), nil
		case b.Pod != "":
			return busyEnded(b.Pod, *o, busy, qs), nil
		case b.Service != "":
			if o.Now.Sub(f.heard) >= reportOverdue {
				c.warn(ctx, n, "ActivatorSilent", "the activator doesn't report, so its services count as in use")
			}
			return c.trafficEnded(ctx, r, f)
		}
		return manualEnded(r, o.Now), nil
	})
}

// retryAt: when to try again after a failed wake. A new request doesn't wait for the pause after an
// older one's. Creation times have whole seconds.
func retryAt(o Observation, requests []api.WakeRequest) time.Time {
	for i := range requests {
		if !requests[i].CreationTimestamp.Time.Before(o.Since.Truncate(time.Second)) {
			return time.Time{}
		}
	}
	return o.Since.Add(backoff(o.Failures))
}

// clocks keeps the two times that live in memory: how long the machine has been silent, and how long
// nothing has needed it.
func (c *Controller) clocks(node string, o *Observation) {
	c.mu.Lock()
	defer c.mu.Unlock()
	m := c.memFor(node)
	if m.State != o.State { // somebody else changed it
		m.QuietSince = time.Time{}
	}
	m.Slept = o.State != Awake && (m.Slept || !o.Answering)
	o.Slept = m.Slept
	since := func(running bool, start *time.Time) time.Duration {
		if !running {
			*start = time.Time{}
			return 0
		}
		if start.IsZero() {
			*start = o.Now
		}
		return o.Now.Sub(*start)
	}
	o.SilentFor = since(!o.Answering, &m.SilentSince)
	o.QuietFor = since(o.Answering && !o.Requested, &m.QuietSince)
}

// act carries out what Decide said and returns the state the machine is in afterwards.
func (c *Controller) act(ctx context.Context, n *corev1.Node, pods []corev1.Pod, o Observation, act Action, requests []api.WakeRequest) (State, error) {
	now := o.Now
	switch act {
	case None:
		if o.State == Awake && o.Answering {
			return o.State, c.kube.OpenGates(ctx, pods, now)
		}
	case Repair:
		// The same steps as a wake, so the node is uncordoned and its pods are ready again.
		if err := c.finishWake(ctx, n, now, o.Suspends); err != nil {
			return o.State, err
		}
		c.count(&c.repairs)
		c.kube.Event(ctx, n, corev1.EventTypeWarning, "SnoozeRepaired",
			"Labelled awake while a snooze was still in place (Job or MaintenanceInProgress); undid the snooze")
		return Awake, nil
	case MarkSnoozing:
		// Hand it back to the state machine: a request wakes it, and it recovers once it answers.
		// It is not cordoned: nothing was suspended here, and Kubernetes already taints a node that is down.
		if err := c.kube.SetState(ctx, n.Name, Snoozing, now, 0); err != nil {
			return o.State, err
		}
		msg := fmt.Sprintf("Labelled awake, but not answering for %s; treating it as snoozing", o.SilentFor.Round(time.Second))
		if o.JobExists || o.Marked {
			msg = "Labelled awake, but not answering and its snooze was never undone; treating it as snoozing"
		}
		c.kube.Event(ctx, n, corev1.EventTypeWarning, "SnoozeStateMismatch", msg)
		return Snoozing, nil
	case Block:
		return Awake, c.kube.Block(ctx, n, now)
	case Unblock:
		return Awake, c.kube.Unblock(ctx, n)
	case StartSnooze:
		ok, err := c.startSnooze(ctx, n, now)
		if err == nil && !ok {
			logf("%s: it was changed during the last checks: looking again", n.Name)
			return o.State, nil
		}
		return Snoozing, err
	case StartWake:
		if err := c.kube.SetState(ctx, n.Name, Waking, now, o.Failures); err != nil {
			return o.State, err
		}
		c.kube.Event(ctx, n, corev1.EventTypeNormal, "Waking", "Waking it because of "+requests[0].Spec.Because.String())
		return Waking, nil
	case FinishWake, Recover:
		failed := o.Suspends
		if o.Slept {
			failed = 0
		} else if act == Recover && o.JobExists {
			failed++
		}
		if err := c.finishWake(ctx, n, now, failed); err != nil {
			return o.State, err
		}
		if act == Recover {
			c.count(&c.recoveries)
			c.kube.Event(ctx, n, corev1.EventTypeNormal, "Awake", "Found running while marked snoozing; returned it to awake")
		} else {
			c.count(&c.wakes)
			c.kube.Event(ctx, n, corev1.EventTypeNormal, "Awake", fmt.Sprintf("Awake after %s", now.Sub(o.Since).Round(time.Second)))
		}
		return Awake, nil
	case WakeFailed:
		failures := o.Failures
		if !o.NoRelay { // without a relay nothing was tried; it wakes as soon as one is back
			failures++
		}
		if err := c.kube.SetState(ctx, n.Name, Snoozing, now, failures); err != nil {
			return o.State, err
		}
		c.count(&c.wakeFailures)
		// The callers behind a traffic request have given up by now; the next one makes a new
		// request, which wakes the machine at once. The others stay and are retried.
		for i := range requests {
			if r := requests[i]; r.Spec.Because.Service != "" {
				r.ResourceVersion = "" // also if it was just used
				if err := c.api.DeleteRequest(ctx, &r); err != nil {
					logf("%s: end wake request %s: %v", n.Name, requests[i].Name, err)
				}
			}
		}
		c.kube.Event(ctx, n, corev1.EventTypeWarning, "SnoozeWakeFailed",
			fmt.Sprintf("Not answering %s after it was marked as waking", c.cfg.Timing.Deadline))
		return Snoozing, nil
	}
	return o.State, nil
}

func (c *Controller) count(n *int) {
	c.mu.Lock()
	*n++
	c.mu.Unlock()
}

// warn reports a problem that needs a person, as an event on the machine and in the metrics. It repeats
// the event only when the message changes, or every hour while the problem stays.
func (c *Controller) warn(ctx context.Context, n *corev1.Node, reason, msg string) {
	now := c.now()
	c.mu.Lock()
	m := c.memFor(n.Name)
	p := m.Problems[reason]
	fire := p.msg != msg || now.Sub(p.warned) >= time.Hour
	if fire {
		p.msg, p.warned = msg, now
	}
	p.seen = true
	m.Problems[reason] = p
	c.mu.Unlock()
	if fire {
		logf("%s: %s: %s", n.Name, reason, msg)
		c.kube.Event(ctx, n, corev1.EventTypeWarning, reason, msg)
	}
}

// warnPolicy reports a problem with a policy as an event on it, and forgets it when problem is empty.
func (c *Controller) warnPolicy(ctx context.Context, p *api.WakePolicy, msg string) {
	key, now := p.Namespace+"/"+p.Name, c.now()
	c.mu.Lock()
	old := c.policyProblems[key]
	fire := msg != "" && (old.msg != msg || now.Sub(old.warned) >= time.Hour)
	if msg == "" {
		delete(c.policyProblems, key)
	} else if fire {
		c.policyProblems[key] = problem{msg: msg, warned: now}
	}
	c.mu.Unlock()
	if fire {
		logf("wake policy %s: %s", key, msg)
		c.kube.event(ctx, corev1.ObjectReference{APIVersion: p.APIVersion, Kind: p.Kind, Namespace: p.Namespace, Name: p.Name, UID: p.UID},
			corev1.EventTypeWarning, "PolicyProblem", msg)
	}
}

// forgetPolicies drops the problems of policies that are gone.
func (c *Controller) forgetPolicies(policies []api.WakePolicy) {
	exists := map[string]bool{}
	for _, p := range policies {
		exists[p.Namespace+"/"+p.Name] = true
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	maps.DeleteFunc(c.policyProblems, func(key string, _ problem) bool { return !exists[key] })
}

// settleProblems forgets the problems that this pass no longer found.
func (c *Controller) settleProblems(node string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	m := c.memFor(node)
	for reason, p := range m.Problems {
		if !p.seen {
			delete(m.Problems, reason)
			continue
		}
		p.seen = false
		m.Problems[reason] = p
	}
}

// forget drops the machines that are gone or no longer managed.
func (c *Controller) forget(known map[string]bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for n := range c.mem {
		if !known[n] {
			delete(c.mem, n)
		}
	}
}

// maintenanceOn: the MaintenanceInProgress condition the controller sets while a node sleeps.
func maintenanceOn(n *corev1.Node) bool {
	for _, c := range n.Status.Conditions {
		if string(c.Type) == condMaint && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

// isSnooze: a live pod of the controller or the activator. If its machine slept, nothing would wake it.
func (c *Controller) isSnooze(p corev1.Pod) bool {
	app := p.Labels["app.kubernetes.io/name"]
	return p.Namespace == c.cfg.Namespace && (app == "snooze-controller" || app == "snooze-activator") &&
		p.DeletionTimestamp == nil && !api.Over(&p)
}

// wakeable finds out whether the machine could be woken again: it needs a zone, a MAC address and a
// live relay in its zone. Whatever is missing is worth a warning right away, also while it is awake.
func (c *Controller) wakeable(ctx context.Context, n *corev1.Node, relays map[string]bool, o *Observation) {
	zone := n.Labels[api.LabelZone]
	switch {
	case zone == "":
		o.CannotWake = fmt.Sprintf("it has no zone: set the %s label", api.LabelZone)
	case api.MAC(n.Annotations) == "":
		if o.Occupied {
			o.CannotWake = "its MAC address is still being looked up"
			return
		}
		o.CannotWake = fmt.Sprintf("no MAC address is known for it: set the %s annotation, or start it once so it can be looked up", api.AnnoMAC)
	case badMAC(n) != nil:
		o.CannotWake = fmt.Sprintf("its MAC address can't be used: %v. Correct the %s annotation, or remove it to use the one that is looked up", badMAC(n), api.AnnoMAC)
	case !relays[zone]:
		o.CannotWake, o.NoRelay = "no relay in zone "+zone, true
	default:
		return
	}
	// Right after a start of the whole cluster, the relays may only just be starting too.
	if o.NoRelay && c.now().Sub(c.started) < relay.Alive {
		return
	}
	c.warn(ctx, n, "CannotWake", o.CannotWake)
}

func badMAC(n *corev1.Node) error {
	_, err := netcard.ParseMAC(api.MAC(n.Annotations))
	return err
}

// startSnooze suspends a machine that is already blocked: label first and Job last, so a crash at any
// step leaves a state Decide recovers from.
//
// The node was read before the last checks, which can take seconds. If somebody changed what the
// decision was based on, for instance with snooze/enabled=false, it does nothing and reports false.
func (c *Controller) startSnooze(ctx context.Context, n *corev1.Node, now time.Time) (bool, error) {
	fresh, err := c.kube.c.CoreV1().Nodes().Get(ctx, n.Name, metav1.GetOptions{})
	if err != nil {
		return false, err
	}
	decidedOn := func(n *corev1.Node) [6]string {
		return [6]string{n.Labels[api.LabelEnabled], n.Labels[api.LabelZone], n.Labels[api.LabelState],
			n.Annotations[api.AnnoBlocked], api.MAC(n.Annotations), strconv.FormatBool(n.Spec.Unschedulable)}
	}
	if decidedOn(fresh) != decidedOn(n) {
		return false, nil
	}
	p := statePatch(Snoozing, now, 0)
	p.version = fresh.ResourceVersion
	if err := c.kube.patchNode(ctx, n.Name, p); apierrors.IsConflict(err) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	if err := c.kube.SetMaintenance(ctx, n.Name, true, now); err != nil {
		return false, err
	}
	if err := c.kube.CreateJob(ctx, c.kube.suspendJob(n.Name)); err != nil {
		return false, err
	}
	c.count(&c.snoozes)
	c.kube.Event(ctx, n, corev1.EventTypeNormal, "Snoozing", "No wake request names it; suspending it to RAM")
	return true, nil
}

// finishWake: Job first (so it can never run again), label last.
func (c *Controller) finishWake(ctx context.Context, n *corev1.Node, now time.Time, failedSuspends int) error {
	if err := c.kube.DeleteJob(ctx, jobName(n.Name)); err != nil {
		return err
	}
	if err := c.kube.SetMaintenance(ctx, n.Name, false, now); err != nil {
		return err
	}
	if err := c.kube.SetAwake(ctx, n, now, failedSuspends); err != nil {
		return err
	}
	c.wakeLoop()
	return nil
}

// Handler serves /metrics and /healthz.
func (c *Controller) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", c.ServeMetrics)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ok")) })
	return mux
}
