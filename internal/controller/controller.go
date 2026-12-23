// Package controller keeps a machine awake while at least one wake request names it, and suspends it
// to RAM when none is left. It keeps no state that matters: the wake requests, the snooze/state label,
// snooze/since and the Snooze Job say where each machine is, so a restart continues from there.
package controller

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	"snooze/controller/internal/access"
	"snooze/controller/internal/api"
	"snooze/controller/internal/relay"
	"snooze/controller/internal/traefik"
)

func logf(format string, a ...any) { log.Printf(format, a...) }

// nodeMem is what the controller keeps in memory per machine. Losing it on restart is safe: QuietSince
// and SilentSince start over, which only delays a decision, and warnings may be repeated once.
type nodeMem struct {
	State       State
	Requests    int
	QuietSince  time.Time          // first pass without a wake request; zero while there is one
	SilentSince time.Time          // first pass that found the machine not answering; zero while it answers
	LastTraffic time.Time          // last request through Traefik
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

	snoozes, wakes, wakeFailures, recoveries, repairs int
}

func New(cfg Config, cs kubernetes.Interface, dyn dynamic.Interface) *Controller {
	return &Controller{cfg: cfg, kube: &Kube{c: cs, cfg: cfg}, api: api.Client{Dynamic: dyn}, now: time.Now, started: time.Now(),
		mem: map[string]*nodeMem{}, answers: map[busyKey]busyAnswer{}, askBusy: askBusy, kick: make(chan struct{}, 1)}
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
	policies  []api.WakePolicy
	jobs      map[string]*batchv1.Job
	relays    map[string]bool // zones with a live relay
	open      int
	metricsOK bool
	asked     map[busyKey]bool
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
	var merr error
	if f.open, merr = traefik.OpenConnections(ctx, c.cfg.MetricsURL, c.cfg.Entrypoint); merr != nil {
		logf("traefik metrics: %v", merr)
	}
	f.metricsOK = merr == nil
	byNode := map[string][]api.WakeRequest{}
	for _, r := range requests {
		byNode[r.Spec.Node] = append(byNode[r.Spec.Node], r)
	}
	known := map[string]bool{}
	for i := range nodes.Items {
		n := &nodes.Items[i]
		if _, managed := n.Labels[api.LabelEnabled]; !managed {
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
	c.unmanaged(ctx, nodes.Items, requests, known)
	return nil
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

func stateOf(n *corev1.Node) State {
	if s := State(n.Labels[api.LabelState]); s == Snoozing || s == Waking {
		return s
	}
	return Awake
}

// unmanaged answers the requests that name a machine snooze doesn't look after.
func (c *Controller) unmanaged(ctx context.Context, nodes []corev1.Node, requests []api.WakeRequest, known map[string]bool) {
	exists := map[string]bool{}
	for _, n := range nodes {
		exists[n.Name] = true
	}
	for i := range requests {
		r := &requests[i]
		if known[r.Spec.Node] {
			continue
		}
		if manualEnded(r, c.now()) != "" {
			if err := c.api.DeleteRequest(ctx, r); err != nil {
				logf("end wake request %s: %v", r.Name, err)
			}
			continue
		}
		msg := fmt.Sprintf("there is no machine called %s", r.Spec.Node)
		if exists[r.Spec.Node] {
			msg = fmt.Sprintf("snooze doesn't manage %s: it has no %s label", r.Spec.Node, api.LabelEnabled)
		}
		if err := c.setStatus(ctx, r, api.Failed, msg, c.now()); err != nil {
			logf("%v", err)
		}
	}
}

func (c *Controller) reconcile(ctx context.Context, n *corev1.Node, requests []api.WakeRequest, f facts) error {
	now, state := c.now(), stateOf(n)
	since, _ := time.Parse(time.RFC3339, n.Annotations[api.AnnoSince])
	failures, _ := strconv.Atoi(n.Annotations[annoFailures])
	pods, err := c.kube.PodsOnNode(ctx, n.Name)
	if err != nil {
		return err
	}
	job, err := c.kube.GetJob(ctx, jobName(n.Name))
	if err != nil {
		return err
	}
	after := c.cfg.DefaultAfter
	if v := n.Annotations[annoAfter]; v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			after = d
		} else {
			logf("%s: bad %s %q", n.Name, annoAfter, v)
		}
	}

	lastSeen, answering := c.kube.Answering(ctx, n, now)

	// Traffic through Traefik is the reason while it is recent or a connection is open.
	c.mu.Lock()
	m := c.memFor(n.Name)
	if m.State != state {
		m.State = state
		m.QuietSince = time.Time{}
	}
	if f.open > 0 && state == Awake {
		m.LastTraffic = now
	}
	traffic := m.LastTraffic
	c.mu.Unlock()
	reasons := map[string]api.Because{}
	because := api.Because{Service: "traefik/" + c.cfg.Entrypoint}
	if !traffic.IsZero() && now.Sub(traffic) < after && !(failures > 0 && state == Snoozing && !traffic.After(since)) {
		reasons[api.NewRequest(n.Name, because).Name] = because
	}
	for _, b := range c.jobReasons(n, state, f.jobs, pods) {
		reasons[api.NewRequest(n.Name, b).Name] = b
	}
	// Only a pod on an awake machine can be asked whether it is busy.
	var qs []question
	if state == Awake {
		qs = questions(f.policies, pods)
		for _, q := range qs {
			f.asked[q.busyKey] = true
		}
	}
	if answering {
		c.askDue(ctx, qs)
	}
	busy, problems, asked := c.busy(qs)
	for pod, b := range busy {
		if b {
			b := api.Because{Pod: pod}
			reasons[api.NewRequest(n.Name, b).Name] = b
		}
	}
	if len(problems) > 0 {
		slices.Sort(problems)
		c.warn(ctx, n, "BusyProbeFailed", strings.Join(problems, "; "))
	}
	requests, err = c.syncRequests(ctx, n, requests, reasons, func(r *api.WakeRequest) string {
		switch b := r.Spec.Because; {
		case b.Manual != "":
			return manualEnded(r, now)
		case b.Job != "":
			return c.jobEnded(b.Job, n, f.jobs, pods)
		case b.Pod != "":
			return busyEnded(b.Pod, state, answering, busy, qs)
		case b == because:
			if f.metricsOK && now.Sub(later(traffic, r.ActiveAt())) >= after {
				return "no traffic for " + after.String()
			}
			return ""
		}
		return ""
	})
	if err != nil {
		return err
	}
	for i := range requests {
		r := &requests[i]
		if r.Spec.Because == because && traffic.Sub(r.ActiveAt()) >= c.cfg.Tick {
			r.Status.LastActive = &metav1.Time{Time: traffic}
			if err := c.api.PatchStatus(ctx, r.Name, api.WakeRequestStatus{LastActive: r.Status.LastActive}); err != nil {
				return err
			}
		}
	}

	o := Observation{
		Now: now, State: state, Since: since, LastSeen: lastSeen, Answering: answering,
		Enabled:   n.Labels[api.LabelEnabled] == "true",
		Requested: len(requests) > 0,
		Occupied:  !f.metricsOK,
		JobExists: job != nil,
		Marked:    maintenanceOn(n),
	}
	if job != nil {
		o.JobCreated = job.CreationTimestamp.Time
	}
	if failures > 0 {
		o.RetryAt = since.Add(backoff(failures))
		for i := range requests {
			// A new request doesn't wait for the pause after an older one's failed wake.
			// Creation times have whole seconds.
			if !requests[i].CreationTimestamp.Time.Before(since.Truncate(time.Second)) {
				o.RetryAt = time.Time{}
			}
		}
	}
	if b := n.Annotations[api.AnnoBlocked]; b != "" {
		at, _ := time.Parse(time.RFC3339, b)
		o.Blocked = true
		if !asked.Before(at) { // every pod has answered since the block
			o.BlockedFor = now.Sub(at)
		}
	}
	if state == Awake && o.Enabled && o.Answering && !o.JobExists {
		looking, err := c.lookupMAC(ctx, n, pods)
		if err != nil {
			return err
		}
		o.Occupied = o.Occupied || looking
	}
	c.wakeable(ctx, n, f.relays, &o)
	c.mu.Lock()
	m.Requests = len(requests)
	if o.Answering {
		m.SilentSince = time.Time{}
	} else {
		if m.SilentSince.IsZero() {
			m.SilentSince = now
		}
		o.SilentFor = now.Sub(m.SilentSince)
	}
	if o.Requested || !o.Answering {
		m.QuietSince = time.Time{}
	} else {
		if m.QuietSince.IsZero() {
			m.QuietSince = now
		}
		o.QuietFor = now.Sub(m.QuietSince)
	}
	c.mu.Unlock()

	act := Decide(o, c.cfg.Timing)
	if act != None {
		logf("%s: %s -> %s (answering=%v requests=%d job=%v)", n.Name, state, act, o.Answering, len(requests), o.JobExists)
	}
	state, err = c.act(ctx, n, pods, o, act, requests, failures)
	if err != nil {
		return err
	}
	c.mu.Lock()
	m.State = state
	c.mu.Unlock()
	for i := range requests {
		p, msg := phase(o, state)
		if err := c.setStatus(ctx, &requests[i], p, msg, now); err != nil {
			return err
		}
		c.remind(ctx, n, &requests[i], now)
	}
	return nil
}

// act carries out what Decide said and returns the state the machine is in afterwards.
func (c *Controller) act(ctx context.Context, n *corev1.Node, pods []corev1.Pod, o Observation, act Action, requests []api.WakeRequest, failures int) (State, error) {
	now := o.Now
	switch act {
	case None:
		if o.State == Awake && o.Answering {
			return o.State, c.openGates(ctx, n, pods, now)
		}
	case Repair:
		// The same steps as a wake, so the node is uncordoned and its pods are ready again.
		if err := c.finishWake(ctx, n, pods, now); err != nil {
			return o.State, err
		}
		c.count(&c.repairs)
		c.kube.Event(ctx, n, corev1.EventTypeWarning, "SnoozeRepaired",
			"Labelled awake while a snooze was still in place (Job or MaintenanceInProgress); undid the snooze")
		return Awake, nil
	case MarkSnoozing:
		// Hand it back to the state machine: a request wakes it, and it recovers once it answers.
		// The gates close so no request reaches its pods before the probe passes. It is not cordoned:
		// nothing was suspended here, and Kubernetes already taints a node that is down.
		if n.Spec.Unschedulable && !o.JobExists && !o.Marked && !o.Blocked {
			// Somebody else cordoned it, so it must stay that way when it is back.
			if err := c.kube.patchNode(ctx, n.Name, nil, map[string]any{annoKeepCordon: "true"}, nil); err != nil {
				return o.State, err
			}
		}
		if err := c.kube.SetState(ctx, n.Name, Snoozing, now, 0); err != nil {
			return o.State, err
		}
		if _, err := c.kube.SetGates(ctx, pods, false, now); err != nil {
			return Snoozing, err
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
		return Snoozing, c.startSnooze(ctx, n, pods, now)
	case StartWake:
		if err := c.kube.SetState(ctx, n.Name, Waking, now, failures); err != nil {
			return o.State, err
		}
		c.kube.Event(ctx, n, corev1.EventTypeNormal, "Waking", "Waking it because of "+requests[0].Spec.Because.String())
		return Waking, nil
	case FinishWake, Recover:
		if err := c.finishWake(ctx, n, pods, now); err != nil {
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
			if requests[i].Spec.Because.Service != "" {
				if err := c.api.DeleteRequest(ctx, &requests[i]); err != nil {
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

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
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

// openGates lets the pods of an awake machine take traffic. A pod with a snooze/probe must pass it
// first. That is the pod's health, and never changes the state of its machine.
func (c *Controller) openGates(ctx context.Context, n *corev1.Node, pods []corev1.Pod, now time.Time) error {
	var ready []corev1.Pod
	for _, p := range pods {
		if !hasGate(&p) || gateValue(&p) == corev1.ConditionTrue {
			continue
		}
		if ok, msg := c.kube.Probe(ctx, &p); !ok {
			logf("%s: its readiness gate stays closed: %s", n.Name, msg)
			continue
		}
		ready = append(ready, p)
	}
	k, err := c.kube.SetGates(ctx, ready, true, now)
	if k > 0 {
		logf("%s: opened the readiness gate on %d pod(s)", n.Name, k)
	}
	return err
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

// startSnooze suspends a machine that is already blocked: label first and Job last, so a crash at any step leaves a state Decide recovers from.
func (c *Controller) startSnooze(ctx context.Context, n *corev1.Node, pods []corev1.Pod, now time.Time) error {
	if err := c.kube.SetState(ctx, n.Name, Snoozing, now, 0); err != nil {
		return err
	}
	if _, err := c.kube.SetGates(ctx, pods, false, now); err != nil {
		return err
	}
	if err := c.kube.SetMaintenance(ctx, n.Name, true, now); err != nil {
		return err
	}
	if err := c.kube.CreateJob(ctx, c.kube.suspendJob(n.Name)); err != nil {
		return err
	}
	c.count(&c.snoozes)
	c.kube.Event(ctx, n, corev1.EventTypeNormal, "Snoozing", "No wake request names it; suspending it to RAM")
	return nil
}

// finishWake: Job first (so it can never run again), label last. The gates open on the next pass,
// each once its own pod is healthy.
func (c *Controller) finishWake(ctx context.Context, n *corev1.Node, pods []corev1.Pod, now time.Time) error {
	if err := c.kube.DeleteJob(ctx, jobName(n.Name)); err != nil {
		return err
	}
	if err := c.kube.Unblock(ctx, n); err != nil {
		return err
	}
	if err := c.kube.SetMaintenance(ctx, n.Name, false, now); err != nil {
		return err
	}
	if err := c.kube.SetState(ctx, n.Name, Awake, now, 0); err != nil {
		return err
	}
	c.wakeLoop()
	return nil
}

// Handler serves /auth (Traefik ForwardAuth), /metrics and /healthz to local callers only.
func (c *Controller) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/auth", c.ServeAuth)
	mux.HandleFunc("/metrics", c.ServeMetrics)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ok")) })
	return access.OnlyLocal(mux, c.cfg.AllowCIDRs)
}
