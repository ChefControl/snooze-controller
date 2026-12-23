// Package relay wakes the machines on its own network. It watches for machines in its zone that the
// controller marked as waking and sends them wake signals until the mark is gone. It decides nothing.
package relay

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	listers "k8s.io/client-go/listers/core/v1"

	"snooze/controller/internal/api"
)

// Alive is how long a relay counts as alive after its last report. The controller and the relay
// both go by it: a relay that can't report doesn't send either, because what it last saw may be old.
const Alive = 30 * time.Second

type Config struct {
	Node        string        // the node it runs on; its zone label says which machines are its own
	Namespace   string        // where it reports
	ResendEvery time.Duration // between two wake signals to one machine
	ReportEvery time.Duration
	Check       time.Duration // how often it looks for due signals
	Send        func(mac string) error
}

type Relay struct {
	cfg   Config
	kube  kubernetes.Interface
	nodes listers.NodeLister
	now   func() time.Time
	sent  map[string]time.Time
	told  string // the last thing logged about the zone, so it is logged once

	mu       sync.Mutex
	reported time.Time
}

func New(cfg Config, cs kubernetes.Interface) *Relay {
	return &Relay{cfg: cfg, kube: cs, now: time.Now, sent: map[string]time.Time{}}
}

func (r *Relay) Run(ctx context.Context) {
	f := informers.NewSharedInformerFactory(r.kube, 0)
	r.nodes = f.Core().V1().Nodes().Lister()
	synced := f.Core().V1().Nodes().Informer().HasSynced
	f.Start(ctx.Done())
	f.WaitForCacheSync(ctx.Done())
	if !synced() {
		return // stopped
	}

	// Reporting has its own loop, so a slow link doesn't delay the signals.
	var wg sync.WaitGroup
	defer wg.Wait()
	wg.Go(func() {
		every(ctx, r.cfg.ReportEvery, func() {
			if err := r.report(ctx); err != nil && ctx.Err() == nil {
				log.Printf("report: %v", err)
			}
		})
	})
	every(ctx, r.cfg.Check, r.signal)
}

func every(ctx context.Context, d time.Duration, f func()) {
	t := time.NewTicker(d)
	defer t.Stop()
	for {
		f()
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// signal sends a wake signal to each waking machine in the zone that is due for one.
func (r *Relay) signal() {
	now := r.now()
	r.mu.Lock()
	alive := now.Sub(r.reported) < Alive
	r.mu.Unlock()
	self, err := r.nodes.Get(r.cfg.Node)
	if err != nil || !alive {
		return
	}
	zone := self.Labels[api.LabelZone]
	r.tellZone(zone)
	if zone == "" {
		return
	}
	nodes, _ := r.nodes.List(labels.SelectorFromSet(labels.Set{api.LabelZone: zone, api.LabelState: api.StateWaking}))
	waking := map[string]bool{}
	for _, n := range nodes {
		waking[n.Name] = true
		if now.Sub(r.sent[n.Name]) < r.cfg.ResendEvery {
			continue
		}
		if r.sent[n.Name].IsZero() {
			log.Printf("%s is waking: sending wake signals", n.Name)
		}
		r.sent[n.Name] = now
		if err := r.send(n); err != nil {
			log.Printf("%s: %v", n.Name, err)
		}
	}
	for n := range r.sent {
		if !waking[n] {
			log.Printf("%s is no longer waking", n)
			delete(r.sent, n)
		}
	}
}

func (r *Relay) send(n *corev1.Node) error {
	mac := api.MAC(n.Annotations)
	if mac == "" {
		return fmt.Errorf("no MAC address is known for it")
	}
	return r.cfg.Send(mac)
}

func (r *Relay) tellZone(zone string) {
	msg := "relay for zone " + zone
	if zone == "" {
		msg = fmt.Sprintf("this node (%s) has no %s label, so there is nothing to wake", r.cfg.Node, api.LabelZone)
	}
	if msg != r.told {
		r.told = msg
		log.Print(msg)
	}
}

// report renews this relay's Lease, which is how the controller knows that it is alive.
func (r *Relay) report(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, r.cfg.ReportEvery)
	defer cancel()
	now := r.now()
	leases := r.kube.CoordinationV1().Leases(r.cfg.Namespace)
	name := "snooze-relay-" + r.cfg.Node
	renew := metav1.NewMicroTime(now)
	body, err := json.Marshal(map[string]any{"spec": map[string]any{"renewTime": renew}})
	if err != nil {
		return err
	}
	_, err = leases.Patch(ctx, name, types.MergePatchType, body, metav1.PatchOptions{})
	if apierrors.IsNotFound(err) {
		_, err = leases.Create(ctx, &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{api.LabelRelay: "true"}},
			Spec:       coordinationv1.LeaseSpec{HolderIdentity: &r.cfg.Node, RenewTime: &renew},
		}, metav1.CreateOptions{})
	}
	if err != nil {
		return err
	}
	r.mu.Lock()
	r.reported = now
	r.mu.Unlock()
	return nil
}
