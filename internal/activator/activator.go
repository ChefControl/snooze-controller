// Package activator carries all traffic to the managed services. It holds a connection while the
// machine behind it wakes up, and it knows when a service has gone quiet.
//
// It talks to the controller only through the cluster: it creates a wake request before it lets any
// traffic through, writes on the request when the service was last used, and then reports the time.
// The report vouches for everything up to that moment, so the controller ends a request only when the
// activator has said for the whole quiet time that nobody used the service.
package activator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	corelisters "k8s.io/client-go/listers/core/v1"
	discoverylisters "k8s.io/client-go/listers/discovery/v1"
	"k8s.io/client-go/tools/cache"

	"snooze/controller/internal/api"
)

type Config struct {
	Namespace   string
	Name        string        // this pod, for the report
	Bind        string        // address to listen on; empty: all
	Hold        time.Duration // how long a connection is held while its machine wakes
	ReportEvery time.Duration
	Check       time.Duration // how often a held connection looks whether it may go on
	Sniff       time.Duration // how long to wait for a caller to speak first, if the port doesn't say what it is
}

type Activator struct {
	cfg  Config
	kube kubernetes.Interface
	api  api.Client

	nodes    corelisters.NodeLister
	pods     corelisters.PodLister
	slices   discoverylisters.EndpointSliceLister
	config   corelisters.ConfigMapNamespaceLister
	policies cache.GenericLister
	requests cache.GenericLister

	ready atomic.Bool   // it knows the cluster and listens
	kick  chan struct{} // report now

	mu       sync.Mutex
	services map[string]*service // by namespace/name
	ports    map[int32]*listener
	flows    map[*flow]struct{}

	spooled atomic.Int64 // bytes of request bodies in memory

	beat atomic.Pointer[time.Time] // the time in the last report, whether or not it arrived
}

func New(cfg Config, cs kubernetes.Interface, dyn dynamic.Interface) *Activator {
	return &Activator{cfg: cfg, kube: cs, api: api.Client{Dynamic: dyn}, kick: make(chan struct{}, 1),
		services: map[string]*service{}, ports: map[int32]*listener{}, flows: map[*flow]struct{}{}}
}

// Run carries traffic until ctx ends. Then the open connections drop.
func (a *Activator) Run(ctx context.Context) {
	strip := informers.WithTransform(func(o any) (any, error) {
		if m, ok := o.(metav1.Object); ok {
			m.SetManagedFields(nil) // half of the memory, and nobody here reads them
		}
		return o, nil
	})
	f := informers.NewSharedInformerFactoryWithOptions(a.kube, 0, strip)
	a.nodes, a.pods, a.slices = f.Core().V1().Nodes().Lister(), f.Core().V1().Pods().Lister(), f.Discovery().V1().EndpointSlices().Lister()
	// Only the one ConfigMap it may read.
	cf := informers.NewSharedInformerFactoryWithOptions(a.kube, 0, strip, informers.WithNamespace(a.cfg.Namespace),
		informers.WithTweakListOptions(func(o *metav1.ListOptions) { o.FieldSelector = "metadata.name=" + api.PortsMap }))
	a.config = cf.Core().V1().ConfigMaps().Lister().ConfigMaps(a.cfg.Namespace)
	df := dynamicinformer.NewDynamicSharedInformerFactory(a.api.Dynamic, 0)
	a.policies, a.requests = df.ForResource(api.WakePolicies).Lister(), df.ForResource(api.WakeRequests).Lister()

	changed := make(chan struct{}, 1)
	poke := func(any) {
		select {
		case changed <- struct{}{}:
		default:
		}
	}
	onChange := cache.ResourceEventHandlerFuncs{AddFunc: poke, UpdateFunc: func(_, o any) { poke(o) }, DeleteFunc: poke}
	_, err1 := cf.Core().V1().ConfigMaps().Informer().AddEventHandler(onChange)
	_, err2 := df.ForResource(api.WakePolicies).Informer().AddEventHandler(onChange)
	_, err3 := df.ForResource(api.WakeRequests).Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{DeleteFunc: a.requestGone})
	if err := errors.Join(err1, err2, err3); err != nil {
		log.Printf("watch the cluster: %v", err)
		return
	}
	f.Start(ctx.Done())
	cf.Start(ctx.Done())
	df.Start(ctx.Done())
	f.WaitForCacheSync(ctx.Done())
	cf.WaitForCacheSync(ctx.Done())
	df.WaitForCacheSync(ctx.Done())
	if ctx.Err() != nil {
		return
	}

	a.sync()
	a.ready.Store(true)
	var wg sync.WaitGroup
	wg.Go(func() {
		t := time.NewTicker(a.cfg.ReportEvery)
		defer t.Stop()
		for {
			if err := a.report(ctx); err != nil && ctx.Err() == nil {
				log.Printf("report: %v", err)
			}
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			case <-a.kick:
			}
		}
	})
	retry := time.NewTicker(10 * time.Second) // for a port that could not be opened
	defer retry.Stop()
	for {
		select {
		case <-ctx.Done():
			a.close()
			wg.Wait()
			return
		case <-changed:
		case <-retry.C:
		}
		a.sync()
	}
}

func (a *Activator) allPolicies() []api.WakePolicy {
	objs, _ := a.policies.List(labels.Everything())
	out := make([]api.WakePolicy, 0, len(objs))
	for _, o := range objs {
		if p, err := api.Policy(o); err == nil {
			out = append(out, *p)
		} else {
			log.Printf("wake policy: %v", err)
		}
	}
	return out
}

// allPorts is what the controller has handed out. It never takes that from the EndpointSlices, which the
// owner of a namespace may be able to write: a wrong port there would lead to somebody else's service.
func (a *Activator) allPorts() (api.Ports, error) {
	cm, err := a.config.Get(api.PortsMap)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return api.ReadPorts(cm)
}

// sync listens on the ports the controller has handed out, for the services that have a policy.
func (a *Activator) sync() {
	policies := a.allPolicies()
	ports, err := a.allPorts()
	if err != nil {
		log.Printf("%v: going on with the ports as they were", err)
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	keepPort, keepService := map[int32]bool{}, map[string]bool{}
	for key, listeners := range ports {
		namespace, name, _ := strings.Cut(key, "/")
		p := api.PolicyFor(policies, namespace, name)
		if p == nil {
			continue
		}
		keepService[key] = true
		svc := a.services[key]
		if svc == nil {
			svc = newService(a, namespace, name)
			a.services[key] = svc
		}
		svc.policy.Store(p)
		for portName, port := range listeners {
			n := port.Number
			keepPort[n] = true
			kind := kindOf(portName, port.AppProtocol)
			if l := a.ports[n]; l != nil {
				if l.svc == svc && l.port == portName && l.kind == kind {
					continue
				}
				l.close()
				delete(a.ports, n)
			}
			l, err := a.listen(n, svc, portName, kind)
			if err != nil {
				log.Printf("listen for service %s: %v", key, err)
				continue
			}
			a.ports[n] = l
		}
	}
	for n, l := range a.ports {
		if !keepPort[n] {
			l.close()
			delete(a.ports, n)
		}
	}
	for key := range a.services {
		if !keepService[key] {
			delete(a.services, key)
		}
	}
}

func (a *Activator) close() {
	a.ready.Store(false)
	a.mu.Lock()
	open := slices.Collect(maps.Values(a.ports))
	for _, l := range open {
		l.close()
	}
	a.mu.Unlock()
	for _, l := range open { // so that held callers get an answer
		<-l.closed
	}
}

func (a *Activator) service(key string) *service {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.services[key]
}

// requestGone notices that a wake request was deleted.
func (a *Activator) requestGone(obj any) {
	if t, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = t.Obj
	}
	if _, ok := obj.(*unstructured.Unstructured); !ok {
		return
	}
	if r, err := api.Request(obj); err == nil {
		if s := a.service(r.Spec.Because.Service); s != nil {
			s.lostRequest(r.Name)
		}
	}
}

// report tells the controller when each service was last used, and then that this is up to date.
//
// The order matters. The time of the report is taken first, so any use it misses is later than it. And
// it is only sent if every use was written, so a service never looks quieter than it is.
func (a *Activator) report(ctx context.Context) error {
	now := time.Now()
	a.checkFlows(now)
	// From here on, a service that this report would call quiet has to ask for its wake request again.
	// That holds even if the report fails: it may arrive although the answer doesn't.
	a.beat.Store(&now)
	a.mu.Lock()
	services := make([]*service, 0, len(a.services))
	for _, s := range a.services {
		services = append(services, s)
	}
	a.mu.Unlock()

	// Requests from before a restart. Nobody knows what happened since, so they count as used now.
	objs, err := a.requests.List(labels.Everything())
	if err != nil {
		return err
	}
	for _, o := range objs {
		if r, err := api.Request(o); err == nil && r.Spec.Because.Service != "" {
			if s := a.service(r.Spec.Because.Service); s != nil {
				s.adopt(r, now)
			}
		}
	}
	a.mu.Lock()
	for f := range a.flows {
		if f.waiting.Load() {
			f.svc.usedOn(f.to.node, now)
		}
	}
	a.mu.Unlock()
	var errs []error
	for _, s := range services {
		if err := errors.Join(s.report(ctx, now), s.reportOthers(ctx)); err != nil {
			errs = append(errs, fmt.Errorf("service %s: %w", s.key(), err))
		}
	}
	if err := errors.Join(errs...); err != nil {
		return err
	}
	return a.vouch(ctx, now)
}

func (a *Activator) lastBeat() time.Time {
	if t := a.beat.Load(); t != nil {
		return *t
	}
	return time.Time{}
}

func (a *Activator) vouch(ctx context.Context, now time.Time) error {
	reports := a.kube.CoreV1().ConfigMaps(a.cfg.Namespace)
	data := map[string]string{api.ReportKey: now.UTC().Format(time.RFC3339Nano), "by": a.cfg.Name}
	body, err := json.Marshal(map[string]any{"data": data})
	if err != nil {
		return err
	}
	_, err = reports.Patch(ctx, api.ReportMap, types.MergePatchType, body, metav1.PatchOptions{})
	if apierrors.IsNotFound(err) {
		_, err = reports.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: api.ReportMap}, Data: data}, metav1.CreateOptions{})
	}
	return err
}

func (a *Activator) reportSoon() {
	select {
	case a.kick <- struct{}{}:
	default:
	}
}

// Handler serves /healthz, /readyz and /metrics.
func (a *Activator) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !a.ready.Load() {
			http.Error(w, "starting", http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte("ok"))
	})
	mux.HandleFunc("/metrics", a.serveMetrics)
	return mux
}

func (a *Activator) serveMetrics(w http.ResponseWriter, _ *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var held, inUse, wakes strings.Builder
	for key, s := range a.services {
		s.mu.Lock()
		fmt.Fprintf(&held, "snooze_held_connections{service=%q} %d\n", key, s.waiting)
		fmt.Fprintf(&inUse, "snooze_requests_in_flight{service=%q} %d\n", key, s.inflight)
		fmt.Fprintf(&wakes, "snooze_holds_total{service=%q} %d\n", key, s.holds)
		s.mu.Unlock()
	}
	fmt.Fprintf(w, "# TYPE snooze_held_connections gauge\n%s# TYPE snooze_requests_in_flight gauge\n%s# TYPE snooze_holds_total counter\n%s", &held, &inUse, &wakes)
	fmt.Fprintf(w, "# TYPE snooze_open_flows gauge\nsnooze_open_flows %d\n", len(a.flows))
}

// flow is one caller's connection or request on its way to one pod.
type flow struct {
	svc       *service
	to        backend
	cancel    context.CancelCauseFunc
	waiting   atomic.Bool // a web request that waits for its answer
	ignored   bool        // it doesn't keep the machine awake
	downSince time.Time   // since when its machine hasn't been awake
}

func (a *Activator) track(f *flow) *flow {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.flows[f] = struct{}{}
	return f
}

func (a *Activator) untrack(f *flow) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.flows, f)
}

// checkFlows ends the ones whose other end is gone for good. Nothing else would: a silent connection
// must outlive a sleep, so there are no keep-alives towards the pods.
func (a *Activator) checkFlows(now time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for f := range a.flows {
		n, err := a.nodes.Get(f.to.node)
		if err == nil && stateOf(n) == api.StateAwake {
			f.downSince = time.Time{}
		} else if f.downSince.IsZero() {
			f.downSince = now
		}
		p, perr := a.pods.Pods(f.to.pod.Namespace).Get(f.to.pod.Name)
		switch {
		case perr != nil || p.UID != f.to.pod.UID || p.Status.PodIP != f.to.pod.Status.PodIP || api.Over(p):
			f.cancel(errors.New("the pod is gone"))
		case err != nil || n.Status.NodeInfo.BootID != f.to.boot:
			f.cancel(errors.New("the machine was restarted"))
		case f.ignored && !f.downSince.IsZero():
			f.cancel(errors.New("the machine went to sleep"))
		// A machine never sleeps while a web request waits for its answer, so this one crashed or lost
		// its network. Giving up lets the wake request end if nobody else needs the machine.
		case f.waiting.Load() && !f.downSince.IsZero() && now.Sub(f.downSince) > a.cfg.Hold:
			f.cancel(errors.New("the machine is gone"))
		}
	}
}

func stateOf(n *corev1.Node) string {
	if s := n.Labels[api.LabelState]; s == api.StateSnoozing || s == api.StateWaking {
		return s
	}
	return api.StateAwake
}

func (a *Activator) listen(port int32, svc *service, name string, kind portKind) (*listener, error) {
	ln, err := net.Listen("tcp", net.JoinHostPort(a.cfg.Bind, fmt.Sprint(port)))
	if err != nil {
		return nil, err
	}
	return serve(ln, svc, name, kind), nil
}
