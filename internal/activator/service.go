package activator

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"net"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"

	"snooze/controller/internal/api"
)

// service is one managed service.
type service struct {
	a               *Activator
	namespace, name string
	policy          atomic.Pointer[api.WakePolicy]

	mu       sync.Mutex
	lastUse  time.Time
	inflight int // web requests that wait for their answer
	waiting  int // callers held right now
	holds    int
	opening  map[string]*opening // by port
	req      *request
	epochs   int
	checked  int                  // the epoch of req in which the machine was seen awake
	others   map[string]time.Time // last use of pods on a machine that the service has moved away from
	dropped  time.Time            // when the last wake request went away
	verified map[endpoint]string  // what passed its readiness probe, and in which awake period
	verify   time.Time            // when the last look at the rest began
	turn     int                  // whose turn it is
}

func newService(a *Activator, namespace, name string) *service {
	return &service{a: a, namespace: namespace, name: name, opening: map[string]*opening{}, verified: map[endpoint]string{}, others: map[string]time.Time{}}
}

// endpoint is one port of one pod.
type endpoint struct {
	pod  types.UID
	port string
}

// request is the wake request of the service, as far as the activator knows for certain.
type request struct {
	name, node string
	used       time.Time // the last use that is written on it; zero: none yet
	epoch      int       // a new one begins whenever the controller may have ended it in between
}

// backend is where traffic may go.
type backend struct {
	pod        *corev1.Pod
	ports      map[string]int32 // port name to number
	node, boot string
}

func (b backend) addr(port string) string {
	return net.JoinHostPort(b.pod.Status.PodIP, strconv.Itoa(int(b.ports[port])))
}

func (s *service) key() string { return s.namespace + "/" + s.name }

func (s *service) quiet() time.Duration { return s.policy.Load().Spec.QuietTime.Duration }

func (s *service) because() api.Because { return api.Because{Service: s.key()} }

// use says that the service is used now.
func (s *service) use() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastUse = time.Now()
}

// usedOn says that a pod on this machine is used. That matters when the service has moved to another one
// in the meantime: the old pod may still be finishing its answers.
func (s *service) usedOn(node string, t time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.others[node] = t
}

// useFromPod is for data that came from the pod. If the wake request is gone, a new one is due.
func (s *service) useFromPod(node string) {
	s.mu.Lock()
	s.lastUse = time.Now()
	s.others[node] = s.lastUse
	covered := s.covered()
	s.mu.Unlock()
	if !covered {
		s.a.reportSoon()
	}
}

// begin counts a web request as in use until end.
func (s *service) begin() (end func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inflight++
	s.lastUse = time.Now()
	return sync.OnceFunc(func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.inflight--
		s.lastUse = time.Now()
	})
}

// covered: the wake request is certain to be there, whatever the state of the connection to the cluster.
// The controller ends it only after a report that is later than the last use by the quiet time, and
// there has been no such report. The caller holds s.mu.
func (s *service) covered() bool {
	return s.req != nil && !s.req.used.IsZero() && s.a.lastBeat().Sub(s.req.used) < s.quiet()
}

func (s *service) lostRequest(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.req != nil && s.req.name == name {
		s.req, s.dropped = nil, time.Now()
	}
}

func (s *service) adopt(r *api.WakeRequest, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.req == nil && r.DeletionTimestamp == nil && s.dropped.IsZero() {
		s.epochs++
		s.req = &request{name: r.Name, node: r.Spec.Node, epoch: s.epochs}
		s.lastUse = now
	}
}

// report writes when the service was last used, if that isn't written yet.
func (s *service) report(ctx context.Context, now time.Time) error {
	s.mu.Lock()
	active := s.inflight > 0 || s.waiting > 0
	if active && s.lastUse.Before(now) {
		s.lastUse = now
	}
	req, last := s.req, s.lastUse
	missing := req == nil && (active || last.After(s.dropped)) && !last.IsZero()
	s.mu.Unlock()
	if missing {
		err := s.request(ctx)
		if errors.Is(err, errNoMachine) { // then there is none to keep awake either
			if !active {
				s.mu.Lock()
				s.dropped = now // forget this use, or it would wake a machine much later
				s.mu.Unlock()
			}
			return nil
		}
		return err
	}
	if req == nil || !last.Truncate(time.Second).After(req.used) {
		return nil
	}
	err := s.write(ctx, req, last)
	if apierrors.IsNotFound(err) {
		s.lostRequest(req.name)
		if err = s.request(ctx); errors.Is(err, errNoMachine) {
			return nil
		}
	}
	return err
}

// reportOthers keeps the machines awake that the service has left, for as long as they are still in use.
func (s *service) reportOthers(ctx context.Context) error {
	s.mu.Lock()
	uses := s.others
	s.others = map[string]time.Time{}
	if s.req != nil {
		delete(uses, s.req.node)
	}
	s.mu.Unlock()
	var errs []error
	for node, last := range uses {
		r := api.NewRequest(node, s.because())
		// Not when it was used, but now: somebody may just have made this one the service's own request.
		err := s.stamp(ctx, r.Name, time.Now())
		if apierrors.IsNotFound(err) {
			if _, err = s.a.api.CreateRequest(ctx, r); err == nil || apierrors.IsAlreadyExists(err) {
				err = s.stamp(ctx, r.Name, time.Now())
			}
		}
		if err != nil { // nothing may be vouched for until it is written
			s.mu.Lock()
			if s.others[node].Before(last) {
				s.others[node] = last
			}
			s.mu.Unlock()
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// stamp puts the last use on a wake request.
func (s *service) stamp(ctx context.Context, name string, last time.Time) error {
	return s.a.api.PatchStatus(ctx, name, api.WakeRequestStatus{LastActive: &metav1.Time{Time: last}})
}

// write puts the last use on the service's wake request.
func (s *service) write(ctx context.Context, req *request, last time.Time) error {
	last = last.Truncate(time.Second) // what the API stores
	if err := s.stamp(ctx, req.name, last); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.req == nil || s.req.name != req.name {
		return nil // it was deleted or replaced in the meantime
	}
	epoch := s.req.epoch
	if !s.covered() {
		s.epochs++
		epoch = s.epochs
	}
	s.req = &request{name: req.name, node: req.node, used: last, epoch: epoch}
	return nil
}

// request makes sure that there is a wake request for the machine the service runs on.
func (s *service) request(ctx context.Context) error {
	node, err := s.locate()
	if err != nil {
		return err
	}
	s.mu.Lock()
	have, r := s.covered() && s.req.node == node, s.req
	s.mu.Unlock()
	if have {
		// After a failed wake the controller deletes the request in any case. The cache shows that,
		// apart from the first moments.
		if _, err := s.a.requests.Get(r.name); err == nil || time.Since(r.used) < 5*time.Second {
			return nil
		}
	}
	return s.create(ctx, node)
}

func (s *service) create(ctx context.Context, node string) error {
	r := api.NewRequest(node, s.because())
	if _, err := s.a.api.CreateRequest(ctx, r); err == nil {
		log.Printf("service %s is used: created wake request %s for %s", s.key(), r.Name, node)
	} else if !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create a wake request: %w", err)
	}
	now := time.Now().Truncate(time.Second)
	if err := s.stamp(ctx, r.Name, now); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.epochs++
	s.req = &request{name: r.Name, node: node, used: now, epoch: s.epochs}
	return nil
}

var errNoMachine = errors.New("no pod of the service is on a machine, and none names one")

// locate finds the machine the service runs on. Its pods stay bound to it while it sleeps. A pod that
// isn't placed yet may name the machine in its node selector.
func (s *service) locate() (string, error) {
	pods, err := s.a.pods.Pods(s.namespace).List(labels.SelectorFromSet(s.policy.Load().Spec.Selector))
	if err != nil {
		return "", err
	}
	best, rank := "", 0
	for _, p := range pods {
		if api.Over(p) {
			continue // it can stay listed for days, on a machine the service left long ago
		}
		node, r := p.Spec.NodeName, 3
		switch {
		case node == "":
			node, r = s.nodeByHostname(p.Spec.NodeSelector[corev1.LabelHostname]), 2
		case p.DeletionTimestamp != nil:
			r = 1
		case podReady(p):
			r = 4
		}
		if node != "" && (r > rank || r == rank && node < best) {
			best, rank = node, r
		}
	}
	if best == "" {
		return "", errNoMachine
	}
	return best, nil
}

func (s *service) nodeByHostname(host string) string {
	if host == "" {
		return ""
	}
	nodes, _ := s.a.nodes.List(labels.SelectorFromSet(labels.Set{corev1.LabelHostname: host}))
	for _, n := range nodes {
		return n.Name
	}
	return ""
}

func podReady(p *corev1.Pod) bool {
	i := slices.IndexFunc(p.Status.Conditions, func(c corev1.PodCondition) bool { return c.Type == corev1.PodReady })
	return i >= 0 && p.Status.Conditions[i].Status == corev1.ConditionTrue
}

// opening is one attempt to let traffic through to one port, shared by everyone who waits for it.
type opening struct {
	port    string
	waiting int
	done    chan struct{}
	to      backend
}

// acquire returns a pod that takes traffic for the port now: the preferred one if it can, or else the
// next in turn. While there is none, it holds the caller until ctx ends.
func (s *service) acquire(ctx context.Context, port string, prefer types.UID) (backend, error) {
	s.mu.Lock()
	s.lastUse = time.Now()
	s.turn++
	if to, ok := s.open(port, prefer); ok {
		s.mu.Unlock()
		return to, nil
	}
	o := s.opening[port]
	if o == nil {
		o = &opening{port: port, done: make(chan struct{})}
		s.opening[port] = o
		go s.keepOpening(o)
	}
	o.waiting++
	s.waiting++
	s.holds++
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		o.waiting--
		s.waiting--
		s.mu.Unlock()
	}()
	select {
	case <-o.done:
		s.mu.Lock()
		defer s.mu.Unlock()
		s.turn++
		if to, ok := s.open(port, prefer); ok {
			return to, nil // so that those who were held don't all go to one pod
		}
		return o.to, nil
	case <-ctx.Done():
		return backend{}, context.Cause(ctx)
	}
}

// isOpen: a caller for this port wouldn't have to wait.
func (s *service) isOpen(port string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.open(port, "")
	return ok
}

// open finds a pod that traffic can go to without any waiting. The caller holds s.mu.
//
// The cache may not show yet that the machine is about to sleep. That can't be the case as long as the
// wake request has been there without a gap since the machine was last seen awake, not from the cache.
func (s *service) open(port string, prefer types.UID) (backend, bool) {
	if !s.covered() || s.req.epoch != s.checked {
		return backend{}, false
	}
	n, err := s.a.nodes.Get(s.req.node)
	if err != nil || !awake(n) {
		return backend{}, false
	}
	var pass, rest []backend
	for _, b := range s.backends(n, port) {
		switch {
		case s.verified[endpoint{b.pod.UID, port}] != period(n):
			rest = append(rest, b)
		case b.pod.UID == prefer:
			return b, true
		default:
			pass = append(pass, b)
		}
	}
	if len(pass) == 0 {
		return backend{}, false
	}
	if len(rest) > 0 && time.Since(s.verify) >= time.Second { // a new pod, or one that was slower to wake
		s.verify = time.Now()
		go s.probeAll(context.Background(), n, port, rest)
	}
	return pass[s.turn%len(pass)], true
}

// awake: the controller says so, and isn't about to put the machine to sleep.
func awake(n *corev1.Node) bool {
	return stateOf(n) == api.StateAwake && n.Annotations[api.AnnoBlocked] == ""
}

// period names the stretch of time that a machine has been awake for.
func period(n *corev1.Node) string {
	return n.Annotations[api.AnnoSince] + "/" + n.Status.NodeInfo.BootID
}

// backends lists the pods on a machine that Kubernetes lists as ready behind the internal service, and
// that have the port.
func (s *service) backends(n *corev1.Node, port string) []backend {
	list, _ := s.a.slices.EndpointSlices(s.namespace).List(labels.SelectorFromSet(labels.Set{
		discoveryv1.LabelServiceName: api.InternalService(s.name)}))
	byPod := map[types.UID]backend{}
	for _, slice := range list {
		for _, e := range slice.Endpoints {
			if e.Conditions.Ready == nil || !*e.Conditions.Ready || e.TargetRef == nil || e.TargetRef.Kind != "Pod" {
				continue
			}
			p, err := s.a.pods.Pods(s.namespace).Get(e.TargetRef.Name)
			if err != nil || p.UID != e.TargetRef.UID || p.Spec.NodeName != n.Name || p.Status.PodIP == "" {
				continue
			}
			b, ok := byPod[p.UID]
			if !ok {
				b = backend{pod: p, node: n.Name, boot: n.Status.NodeInfo.BootID, ports: map[string]int32{}}
				byPod[p.UID] = b
			}
			for _, p := range slice.Ports {
				if p.Name != nil && p.Port != nil && (p.Protocol == nil || *p.Protocol == corev1.ProtocolTCP) {
					b.ports[*p.Name] = *p.Port
				}
			}
		}
	}
	out := make([]backend, 0, len(byPod))
	for _, b := range byPod {
		if b.ports[port] != 0 {
			out = append(out, b)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].pod.Name < out[j].pod.Name })
	return out
}

// keepOpening tries to let traffic through until that works or nobody waits any more.
func (s *service) keepOpening(o *opening) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	said := ""
	for {
		to, err := s.tryOpen(ctx, o.port)
		if err == nil {
			o.to = to
			s.mu.Lock()
			delete(s.opening, o.port)
			s.mu.Unlock()
			close(o.done)
			if said != "" {
				log.Printf("service %s: open", s.key())
			}
			return
		}
		if msg := err.Error(); msg != said {
			said = msg
			log.Printf("service %s: holding connections: %s", s.key(), msg)
		}
		time.Sleep(s.a.cfg.Check)
		s.mu.Lock()
		if o.waiting == 0 {
			delete(s.opening, o.port)
			s.mu.Unlock()
			return
		}
		s.mu.Unlock()
	}
}

// tryOpen makes the checks before traffic goes through, in this order.
//
// The wake request comes first, and only then does it ask whether the machine is awake and not about
// to sleep. The controller does it the other way round: it blocks the machine, and only then reads the
// requests. So either the controller sees the request, or the activator sees the block.
func (s *service) tryOpen(ctx context.Context, port string) (backend, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := s.request(ctx); err != nil {
		return backend{}, err
	}
	s.mu.Lock()
	req := s.req
	s.mu.Unlock()
	if req == nil {
		return backend{}, errGone
	}
	node := req.node
	if n, err := s.a.nodes.Get(node); err != nil || !awake(n) {
		return backend{}, fmt.Errorf("%s isn't awake yet", node)
	}
	n, err := s.a.kube.CoreV1().Nodes().Get(ctx, node, metav1.GetOptions{}) // the cache may lag
	if err != nil {
		return backend{}, err
	}
	if !awake(n) {
		return backend{}, fmt.Errorf("%s isn't awake yet", node)
	}
	s.mu.Lock()
	if s.req == nil || s.req.epoch != req.epoch || !s.covered() {
		s.mu.Unlock()
		return backend{}, errGone
	}
	s.checked = req.epoch
	maps.DeleteFunc(s.verified, func(_ endpoint, p string) bool { return p != period(n) })
	s.mu.Unlock()
	all := s.backends(n, port)
	if len(all) == 0 {
		return backend{}, errors.New("no pod is listed as ready")
	}
	return s.probeAll(ctx, n, port, all)
}

var errGone = errors.New("its wake request was just ended")

// company is how long the first pod that is ready waits for others, so that they share the work.
const company = 250 * time.Millisecond

// probeAll asks pods whether they are ready, unless they have said so since the machine woke up. It
// returns one that is. The slow ones join when they answer.
func (s *service) probeAll(ctx context.Context, n *corev1.Node, port string, pods []backend) (backend, error) {
	type result struct {
		b   backend
		err error
	}
	results := make(chan result, len(pods))
	for _, b := range pods {
		at := endpoint{b.pod.UID, port}
		s.mu.Lock()
		passed := s.verified[at] == period(n)
		s.mu.Unlock()
		if passed {
			results <- result{b: b}
			continue
		}
		go func() {
			err := probePod(context.WithoutCancel(ctx), b, port, awakeSince(n)) // each probe has its own time limit
			if err == nil {
				s.mu.Lock()
				s.verified[at] = period(n)
				s.mu.Unlock()
			}
			results <- result{b, err}
		}()
	}
	var first backend
	var enough <-chan time.Time
	var errs []string
	for range pods {
		select {
		case r := <-results:
			if r.err != nil {
				errs = append(errs, fmt.Sprintf("pod %s isn't ready: %v", r.b.pod.Name, r.err))
			} else if enough == nil {
				first, enough = r.b, time.After(company)
			}
		case <-enough:
			return first, nil
		case <-ctx.Done():
			return backend{}, ctx.Err()
		}
	}
	if enough != nil {
		return first, nil
	}
	slices.Sort(errs)
	return backend{}, errors.New(strings.Join(errs, "; "))
}

func awakeSince(n *corev1.Node) time.Time {
	t, _ := time.Parse(time.RFC3339, n.Annotations[api.AnnoSince])
	return t
}

// ignored: the path never wakes the machine and doesn't count as use.
func (s *service) ignored(path string) bool {
	for _, p := range s.policy.Load().Spec.IgnorePaths {
		if path == p || strings.HasPrefix(path, strings.TrimSuffix(p, "/")+"/") {
			return true
		}
	}
	return false
}

// awakeBackend is for ignored paths: a pod on an awake machine, or none.
func (s *service) awakeBackend(port string) (backend, bool) {
	node, err := s.locate()
	if err != nil {
		return backend{}, false
	}
	n, err := s.a.nodes.Get(node)
	if err != nil || !awake(n) {
		return backend{}, false
	}
	for _, b := range s.backends(n, port) {
		return b, true
	}
	return backend{}, false
}
