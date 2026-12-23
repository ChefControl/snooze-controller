// Package controller suspends an idle GPU node to RAM and wakes it on the next request.
// It keeps no state of its own: the snooze/state label, snooze/since and the Snooze Job say where
// each node is, so a restart continues from there.
package controller

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"snooze/controller/internal/access"
	"snooze/controller/internal/traefik"
	"snooze/controller/internal/wol"
)

func logf(format string, a ...any) { log.Printf(format, a...) }

// nodeMem is what the controller keeps in memory per node. Losing it on restart is safe:
// LastActivity restarts at "now" (delays a snooze), a lost wake wish is re-sent by the next request, and
// SilentSince starts over, so Leases that went stale while the API was down don't count against a node.
type nodeMem struct {
	State        State
	LastActivity time.Time
	WakeAt       time.Time
	LastPacket   time.Time
	SilentSince  time.Time // first tick that found the node not answering; zero while it answers
	MAC          string
}

type Controller struct {
	cfg  Config
	kube *Kube
	mu   sync.Mutex
	mem  map[string]*nodeMem
	kick chan struct{}
	keys *access.KeyStore // nil: no API keys are checked

	snoozes, wakes, wakeFailures, recoveries, repairs int
	authCounts                                        map[authCount]int
}

func (c *Controller) memFor(node string) *nodeMem {
	m := c.mem[node]
	if m == nil {
		m = &nodeMem{State: Awake, LastActivity: time.Now()}
		c.mem[node] = m
	}
	return m
}

func (c *Controller) Run(ctx context.Context) {
	t := time.NewTicker(c.cfg.Tick)
	defer t.Stop()
	for {
		c.reconcileAll(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-c.kick:
		}
	}
}

func (c *Controller) reconcileAll(ctx context.Context) {
	nodes, err := c.kube.c.CoreV1().Nodes().List(ctx, metav1.ListOptions{LabelSelector: labelEnabled})
	if err != nil {
		logf("list nodes: %v", err)
		return
	}
	open, merr := traefik.OpenConnections(ctx, c.cfg.MetricsURL, c.cfg.Entrypoint)
	if merr != nil {
		logf("traefik metrics: %v", merr)
	}
	for i := range nodes.Items {
		if err := c.reconcile(ctx, &nodes.Items[i], open, merr == nil); err != nil {
			logf("%s: %v", nodes.Items[i].Name, err)
		}
	}
}

func (c *Controller) reconcile(ctx context.Context, n *corev1.Node, open int, metricsOK bool) error {
	now := time.Now()
	state := State(n.Labels[labelState])
	if state != Snoozing && state != Waking {
		state = Awake
	}
	since, _ := time.Parse(time.RFC3339, n.Annotations[annoSince])
	after := c.cfg.DefaultAfter
	if v := n.Annotations[annoAfter]; v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			after = d
		} else {
			logf("%s: bad %s %q", n.Name, annoAfter, v)
		}
	}
	inWindow, werr := InWindow(n.Annotations[annoStayAwake], now, c.cfg.Location)
	if werr != nil {
		logf("%s: %v", n.Name, werr)
		inWindow = true // a broken window keeps the node awake rather than surprising anyone
	}
	pods, err := c.kube.PodsOnNode(ctx, n.Name)
	if err != nil {
		return err
	}
	job, err := c.kube.GetJob(ctx, n.Name)
	if err != nil {
		return err
	}

	c.mu.Lock()
	m := c.memFor(n.Name)
	m.State = state
	m.MAC = n.Annotations[annoMAC]
	if open > 0 {
		m.LastActivity = now
	}
	o := Observation{
		Now: now, State: state, Since: since,
		Enabled:          n.Labels[labelEnabled] == "true",
		After:            after,
		InStayAwake:      inWindow,
		OtherJobsRunning: c.kube.OtherJobsRunning(pods),
		MetricsOK:        metricsOK,
		OpenConns:        open,
		LastActivity:     m.LastActivity,
		WakeWanted:       !m.WakeAt.IsZero() && m.WakeAt.After(since),
		JobExists:        job != nil,
		Marked:           maintenanceOn(n),
	}
	c.mu.Unlock()
	if job != nil {
		o.JobCreated = job.CreationTimestamp.Time
	}
	o.NodeAnswering = c.kube.Answering(ctx, n, now)
	c.mu.Lock()
	if o.NodeAnswering {
		m.SilentSince = time.Time{}
	} else {
		if m.SilentSince.IsZero() {
			m.SilentSince = now
		}
		o.SilentFor = now.Sub(m.SilentSince)
	}
	c.mu.Unlock()
	probeMsg := ""
	if NeedsProbe(o, c.cfg.Timing) {
		o.ProbeOK, probeMsg = c.kube.Probe(ctx, pods)
	}

	act := Decide(o, c.cfg.Timing)
	if act != None && act != ResendWake {
		logf("%s: %s -> %s (answering=%v open=%d idle=%s job=%v probe=%v %s)", n.Name, state, act,
			o.NodeAnswering, open, now.Sub(o.LastActivity).Round(time.Second), o.JobExists, o.ProbeOK, probeMsg)
	}
	switch act {
	case None:
		if state == Awake {
			// New pods on an awake node get their gate opened, so rollouts don't stall.
			if k, err := c.kube.SetGates(ctx, pods, true, now); err != nil {
				return err
			} else if k > 0 {
				logf("%s: opened the readiness gate on %d new pod(s)", n.Name, k)
			}
		}
		return nil
	case Repair:
		// The same steps as a wake, so the node is uncordoned and its pods are ready again.
		if err := c.finishWake(ctx, n, pods, now); err != nil {
			return err
		}
		c.mu.Lock()
		c.repairs++
		c.mu.Unlock()
		c.kube.Event(ctx, n, corev1.EventTypeWarning, "SnoozeRepaired",
			"Labelled awake while a snooze was still in place (Job or MaintenanceInProgress); undid the snooze")
		return nil
	case MarkSnoozing:
		// Hand it back to the state machine: a request wakes it, and it recovers once it answers.
		// The gates close so no request reaches its pods before the probe passes. It is not cordoned:
		// nothing was suspended here, and Kubernetes already taints a node that is down.
		if err := c.kube.SetState(ctx, n.Name, Snoozing, now); err != nil {
			return err
		}
		c.setMem(n.Name, Snoozing)
		if _, err := c.kube.SetGates(ctx, pods, false, now); err != nil {
			return err
		}
		msg := fmt.Sprintf("Labelled awake, but not answering for %s; treating it as snoozing", o.SilentFor.Round(time.Second))
		if o.JobExists || o.Marked {
			msg = "Labelled awake, but not answering and its snooze was never undone; treating it as snoozing"
		}
		c.kube.Event(ctx, n, corev1.EventTypeWarning, "SnoozeStateMismatch", msg)
		return nil
	case StartSnooze:
		return c.startSnooze(ctx, n, pods, now)
	case StartWake:
		if err := c.kube.SetState(ctx, n.Name, Waking, now); err != nil {
			return err
		}
		c.setMem(n.Name, Waking)
		c.kube.Event(ctx, n, corev1.EventTypeNormal, "Waking", "A request arrived; sending Wake-on-LAN packets")
		c.sendPacket(n.Name, true)
		return nil
	case ResendWake:
		c.sendPacket(n.Name, false)
		return nil
	case FinishWake, Recover:
		if err := c.finishWake(ctx, n, pods, now); err != nil {
			return err
		}
		c.mu.Lock()
		if act == FinishWake {
			c.wakes++
		} else {
			c.recoveries++
		}
		c.mu.Unlock()
		msg := fmt.Sprintf("Awake after %s", now.Sub(since).Round(time.Second))
		if act == Recover {
			msg = "The node is answering while marked snoozing; returned it to awake"
		}
		c.kube.Event(ctx, n, corev1.EventTypeNormal, "Awake", msg)
		return nil
	case WakeFailed:
		if err := c.kube.SetState(ctx, n.Name, Snoozing, now); err != nil {
			return err
		}
		c.mu.Lock()
		c.wakeFailures++
		m.WakeAt = time.Time{}
		m.State = Snoozing
		c.mu.Unlock()
		c.kube.Event(ctx, n, corev1.EventTypeWarning, "SnoozeWakeFailed",
			fmt.Sprintf("Not serving %s after the first wake packet (%s); the next request tries again", c.cfg.Timing.Deadline, probeMsg))
		return nil
	}
	return nil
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

func (c *Controller) setMem(node string, s State) {
	c.mu.Lock()
	c.memFor(node).State = s
	c.mu.Unlock()
}

func (c *Controller) sendPacket(node string, force bool) {
	c.mu.Lock()
	m := c.memFor(node)
	due := force || time.Since(m.LastPacket) >= c.cfg.ResendEvery
	if due {
		m.LastPacket = time.Now()
	}
	mac := m.MAC
	c.mu.Unlock()
	if !due {
		return
	}
	if mac == "" {
		logf("%s: no %s annotation, cannot wake it", node, annoMAC)
		return
	}
	if err := wol.Send(mac, c.cfg.Broadcasts); err != nil {
		logf("%s: wake packet: %v", node, err)
	}
}

// startSnooze: label first and Job last, so a crash at any step leaves a state Decide recovers from.
func (c *Controller) startSnooze(ctx context.Context, n *corev1.Node, pods []corev1.Pod, now time.Time) error {
	if err := c.kube.SetState(ctx, n.Name, Snoozing, now); err != nil {
		return err
	}
	c.setMem(n.Name, Snoozing)
	if err := c.kube.Cordon(ctx, n.Name, true); err != nil {
		return err
	}
	if _, err := c.kube.SetGates(ctx, pods, false, now); err != nil {
		return err
	}
	if err := c.kube.SetMaintenance(ctx, n.Name, true, now); err != nil {
		return err
	}
	if err := c.kube.CreateJob(ctx, n.Name); err != nil {
		return err
	}
	c.mu.Lock()
	c.snoozes++
	c.mu.Unlock()
	c.kube.Event(ctx, n, corev1.EventTypeNormal, "Snoozing", "Idle; suspending the node to RAM")
	return nil
}

// finishWake: Job first (so it can never run again), label last.
func (c *Controller) finishWake(ctx context.Context, n *corev1.Node, pods []corev1.Pod, now time.Time) error {
	if err := c.kube.DeleteJob(ctx, n.Name); err != nil {
		return err
	}
	if _, err := c.kube.SetGates(ctx, pods, true, now); err != nil {
		return err
	}
	if err := c.kube.Cordon(ctx, n.Name, false); err != nil {
		return err
	}
	if err := c.kube.SetMaintenance(ctx, n.Name, false, now); err != nil {
		return err
	}
	if err := c.kube.SetState(ctx, n.Name, Awake, now); err != nil {
		return err
	}
	c.mu.Lock()
	m := c.memFor(n.Name)
	m.State = Awake
	m.LastActivity = now // the idle clock starts again from the wake
	m.WakeAt = time.Time{}
	c.mu.Unlock()
	return nil
}

// New builds a controller for cs. With cfg.KeysDir set it loads the API keys, and fails if the
// directory cannot be read.
func New(cfg Config, cs kubernetes.Interface) (*Controller, error) {
	c := &Controller{cfg: cfg, kube: &Kube{c: cs, cfg: cfg}, mem: map[string]*nodeMem{}, kick: make(chan struct{}, 1)}
	if cfg.KeysDir != "" {
		c.keys = access.NewKeyStore(cfg.KeysDir)
		if err := c.keys.Err(); err != nil {
			return nil, fmt.Errorf("SNOOZE_KEYS_DIR: %w", err)
		}
		logf("API keys: %d loaded from %s (%s), mode %s", len(c.keys.Names()), cfg.KeysDir, strings.Join(c.keys.Names(), ", "), cfg.AuthMode)
	} else {
		logf("API keys: none configured (SNOOZE_KEYS_DIR unset), every request is let through")
	}
	return c, nil
}

// Handler serves /auth (Traefik ForwardAuth), /metrics and /healthz to local callers only.
func (c *Controller) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/auth", c.ServeAuth)
	mux.HandleFunc("/metrics", c.ServeMetrics)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ok")) })
	return access.OnlyLocal(mux, c.cfg.AllowCIDRs)
}
