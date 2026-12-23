package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"reflect"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"snooze/controller/internal/api"
)

const (
	labelManaged   = "snooze/managed"  // on a service that leads to the activator, and on its internal one
	annoSelector   = "snooze/selector" // the selector it had before
	labelActivator = "app.kubernetes.io/name=snooze-activator"
	firstPort      = 20000 // the activator listens on one port for each port of each managed service
	lastPort       = 29999
)

// syncServices makes every service named by a policy lead to the activator. Callers keep using the
// normal service. Its selector is taken away, so Kubernetes no longer points it at the pods, and an
// EndpointSlice points it at the activator instead. A second, internal service has the selector: it is
// how the activator finds the pods. When the policy goes away, all of that is undone.
func (c *Controller) syncServices(ctx context.Context, policies []api.WakePolicy) error {
	slicesList, err := c.kube.c.DiscoveryV1().EndpointSlices("").List(ctx, metav1.ListOptions{LabelSelector: api.LabelManagedBy + "=" + api.ManagedBy})
	if err != nil {
		return fmt.Errorf("list endpoint slices: %w", err)
	}
	ours := map[string]*discoveryv1.EndpointSlice{}
	for i := range slicesList.Items {
		s := &slicesList.Items[i]
		ours[s.Namespace+"/"+s.Labels[discoveryv1.LabelServiceName]] = s
	}
	table, err := c.kube.readPorts(ctx)
	if err != nil {
		return err
	}
	activator, err := c.activatorEndpoints(ctx)
	if err != nil {
		return err
	}
	c.forgetPolicies(policies)
	managed := map[string]bool{}
	var errs []error
	for i := range policies {
		p := &policies[i]
		key := p.Namespace + "/" + p.Spec.Service
		if p.Spec.Service == "" {
			c.warnPolicy(ctx, p, "")
			continue
		}
		if api.PolicyFor(policies, p.Namespace, p.Spec.Service) != p {
			c.warnPolicy(ctx, p, "another policy already manages service "+p.Spec.Service)
			continue
		}
		problem, ok, err := c.manage(ctx, p, ours[key], table, activator)
		managed[key] = ok || err != nil
		if err != nil {
			errs = append(errs, fmt.Errorf("service %s: %w", key, err)) // the others go on
			continue
		}
		c.warnPolicy(ctx, p, problem)
	}
	failed, err := c.release(ctx, managed, ours)
	errs = append(errs, err)
	// A service that couldn't be given back still leads to the activator, so it keeps its ports.
	before := len(table.ports)
	maps.DeleteFunc(table.ports, func(key string, _ map[string]api.Port) bool { return !managed[key] && !failed[key] })
	if len(table.ports) != before {
		errs = append(errs, c.kube.writePorts(ctx, table))
	}
	return errors.Join(errs...)
}

// activatorEndpoints lists the addresses of the activator that can take traffic.
func (c *Controller) activatorEndpoints(ctx context.Context) ([]discoveryv1.Endpoint, error) {
	pods, err := c.kube.c.CoreV1().Pods(c.cfg.Namespace).List(ctx, metav1.ListOptions{LabelSelector: labelActivator})
	if err != nil {
		return nil, fmt.Errorf("list activator pods: %w", err)
	}
	yes := true
	var out []discoveryv1.Endpoint
	for _, p := range pods.Items {
		if p.DeletionTimestamp == nil && p.Status.PodIP != "" && podReady(&p) {
			node := p.Spec.NodeName
			out = append(out, discoveryv1.Endpoint{Addresses: []string{p.Status.PodIP}, NodeName: &node,
				Conditions: discoveryv1.EndpointConditions{Ready: &yes, Serving: &yes},
				TargetRef:  &corev1.ObjectReference{Kind: "Pod", Namespace: p.Namespace, Name: p.Name, UID: p.UID}})
		}
	}
	return out, nil
}

func podReady(p *corev1.Pod) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// manage leads one service to the activator. It returns a problem that a person has to solve, and
// whether the service can be managed at all. One that can't is left alone, or given back.
//
// The order matters: the mark and the old selector are saved first, so wherever this stops, release
// finds the service and can undo it.
func (c *Controller) manage(ctx context.Context, p *api.WakePolicy, slice *discoveryv1.EndpointSlice, table *portTable, activator []discoveryv1.Endpoint) (problem string, ok bool, err error) {
	services := c.kube.c.CoreV1().Services(p.Namespace)
	svc, err := services.Get(ctx, p.Spec.Service, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return "there is no service " + p.Spec.Service, false, nil
	}
	if err != nil {
		return "", false, err
	}
	direct, err := c.directSlices(ctx, svc)
	if err != nil {
		return "", false, err
	}
	if problem := unmanageable(svc, direct); problem != "" {
		return problem, false, nil
	}
	if conflict, err := c.internalService(ctx, p, svc, false); err != nil || conflict != "" {
		return conflict, false, err
	}
	saved := map[string]any{}
	if len(svc.Spec.Selector) > 0 {
		old, _ := json.Marshal(svc.Spec.Selector)
		if svc.Annotations[annoSelector] != string(old) {
			saved["annotations"] = map[string]string{annoSelector: string(old)}
		}
	}
	if svc.Labels[labelManaged] == "" {
		saved["labels"] = map[string]string{labelManaged: "true"}
	}
	if len(saved) > 0 {
		if err := c.patchService(ctx, svc, saved, nil); err != nil {
			return "", true, err
		}
	}
	if _, err := c.internalService(ctx, p, svc, true); err != nil {
		return "", true, err
	}
	if len(activator) == 0 && slice == nil {
		return "the activator isn't ready, so the service still leads to its pods directly", true, nil
	}
	changed, err := table.assign(svc)
	if err == nil && changed { // before anything leads there
		err = c.kube.writePorts(ctx, table)
	}
	if err != nil {
		return "", true, err
	}
	if err := c.activatorSlice(ctx, svc, slice, table.ports[svc.Namespace+"/"+svc.Name], activator); err != nil {
		return "", true, err
	}
	if len(svc.Spec.Selector) > 0 {
		if err := c.patchService(ctx, svc, map[string]any{}, map[string]any{"selector": nil}); err != nil {
			return "", true, err
		}
		logf("service %s/%s now leads to the activator", svc.Namespace, svc.Name)
	}
	return "", true, c.dropDirect(ctx, svc, direct)
}

// unmanageable says why a service can't go through the activator; empty if it can.
func unmanageable(svc *corev1.Service, direct []discoveryv1.EndpointSlice) string {
	if svc.Labels[labelManaged] == "internal" {
		return svc.Name + " is an internal service of snooze"
	}
	if svc.Spec.Type == corev1.ServiceTypeExternalName || svc.Spec.ClusterIP == corev1.ClusterIPNone {
		return "service " + svc.Name + " has no cluster IP, so its traffic can't go through the activator"
	}
	for _, port := range svc.Spec.Ports {
		if port.Protocol != "" && port.Protocol != corev1.ProtocolTCP {
			return fmt.Sprintf("port %d of service %s is %s, and only TCP goes through the activator: put it in a service of its own", port.Port, svc.Name, port.Protocol)
		}
	}
	// Somebody else keeps these endpoints, and they couldn't be brought back.
	if len(svc.Spec.Selector) == 0 && svc.Labels[labelManaged] == "" && len(direct) > 0 {
		return "service " + svc.Name + " has no selector, and endpoints that were made by hand"
	}
	return ""
}

// patchService changes a service, but only as it was read. If somebody changed it since, for instance
// its selector, that is a conflict, and the next pass starts from what it is now.
func (c *Controller) patchService(ctx context.Context, svc *corev1.Service, meta, spec map[string]any) error {
	if svc.ResourceVersion != "" {
		meta["resourceVersion"] = svc.ResourceVersion
	}
	patch := map[string]any{"metadata": meta}
	if spec != nil {
		patch["spec"] = spec
	}
	body, err := json.Marshal(patch)
	if err != nil {
		return err
	}
	now, err := c.kube.c.CoreV1().Services(svc.Namespace).Patch(ctx, svc.Name, types.MergePatchType, body, metav1.PatchOptions{})
	if err == nil {
		svc.ResourceVersion = now.ResourceVersion
	}
	return err
}

// internalService keeps the second service, which selects the pods the policy covers. Without write it
// only checks that the name is free.
func (c *Controller) internalService(ctx context.Context, p *api.WakePolicy, svc *corev1.Service, write bool) (conflict string, err error) {
	services := c.kube.c.CoreV1().Services(svc.Namespace)
	want := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: api.InternalService(svc.Name), Namespace: svc.Namespace,
			Labels: map[string]string{labelManaged: "internal"}, OwnerReferences: ownedBy(svc)},
		Spec: corev1.ServiceSpec{Selector: p.Spec.Selector},
	}
	for _, port := range svc.Spec.Ports {
		want.Spec.Ports = append(want.Spec.Ports, corev1.ServicePort{Name: port.Name, Protocol: port.Protocol,
			AppProtocol: port.AppProtocol, Port: port.Port, TargetPort: port.TargetPort})
	}
	have, err := services.Get(ctx, want.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		if !write {
			return "", nil
		}
		_, err = services.Create(ctx, want, metav1.CreateOptions{})
		return "", err
	}
	if err != nil {
		return "", err
	}
	if have.Labels[labelManaged] != "internal" {
		return fmt.Sprintf("a service called %s exists already, and isn't snooze's", want.Name), nil
	}
	if !write || reflect.DeepEqual(have.Spec.Selector, want.Spec.Selector) && reflect.DeepEqual(have.Spec.Ports, want.Spec.Ports) {
		return "", nil
	}
	have.Spec.Selector, have.Spec.Ports = want.Spec.Selector, want.Spec.Ports
	_, err = services.Update(ctx, have, metav1.UpdateOptions{})
	return "", err
}

// portTable is the ConfigMap that says which port of the activator belongs to which service. The
// activator goes only by this. The EndpointSlices say the same to Kubernetes, but whoever owns a
// namespace may be able to change the ones there.
type portTable struct {
	cm    *corev1.ConfigMap
	ports api.Ports
}

func (k *Kube) readPorts(ctx context.Context) (*portTable, error) {
	cm, err := k.c.CoreV1().ConfigMaps(k.cfg.Namespace).Get(ctx, api.PortsMap, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return &portTable{ports: api.Ports{}}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the activator's ports: %w", err)
	}
	ports, err := api.ReadPorts(cm)
	if err != nil {
		logf("%v: handing out new ports", err)
	}
	return &portTable{cm: cm, ports: ports}, nil
}

func (k *Kube) writePorts(ctx context.Context, t *portTable) error {
	cms := k.c.CoreV1().ConfigMaps(k.cfg.Namespace)
	var cm *corev1.ConfigMap
	var err error
	if t.cm == nil {
		cm, err = cms.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: api.PortsMap}, Data: t.ports.Data()}, metav1.CreateOptions{})
	} else {
		t.cm.Data = t.ports.Data()
		cm, err = cms.Update(ctx, t.cm, metav1.UpdateOptions{})
	}
	if err != nil {
		return fmt.Errorf("write the activator's ports: %w", err)
	}
	t.cm = cm
	return nil
}

// assign gives each port of the service a port of the activator. Once it has one, it keeps it.
func (t *portTable) assign(svc *corev1.Service) (changed bool, err error) {
	key := svc.Namespace + "/" + svc.Name
	used := map[int32]bool{}
	for other, ports := range t.ports {
		for _, p := range ports {
			used[p.Number] = used[p.Number] || other != key
		}
	}
	have, want := t.ports[key], map[string]api.Port{}
	for _, port := range svc.Spec.Ports {
		p := api.Port{Number: have[port.Name].Number}
		if port.AppProtocol != nil {
			p.AppProtocol = *port.AppProtocol
		}
		if p.Number < firstPort || p.Number > lastPort || used[p.Number] {
			p.Number = 0
		}
		used[p.Number] = true
		want[port.Name] = p
	}
	for _, port := range svc.Spec.Ports {
		p := want[port.Name]
		if p.Number != 0 {
			continue
		}
		for p.Number = firstPort; used[p.Number]; p.Number++ {
		}
		if p.Number > lastPort {
			return false, errors.New("no port is left on the activator")
		}
		used[p.Number], want[port.Name] = true, p
	}
	if maps.Equal(have, want) {
		return false, nil
	}
	t.ports[key] = want
	return true, nil
}

// activatorSlice points the service at the activator.
func (c *Controller) activatorSlice(ctx context.Context, svc *corev1.Service, have *discoveryv1.EndpointSlice, ports map[string]api.Port, activator []discoveryv1.Endpoint) error {
	want := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{Name: svc.Name + "-activator", Namespace: svc.Namespace, OwnerReferences: ownedBy(svc),
			Labels: map[string]string{discoveryv1.LabelServiceName: svc.Name, api.LabelManagedBy: api.ManagedBy}},
		AddressType: discoveryv1.AddressTypeIPv4,
		Endpoints:   activator,
	}
	for _, e := range activator {
		if a, err := netip.ParseAddr(e.Addresses[0]); err == nil && a.Is6() {
			want.AddressType = discoveryv1.AddressTypeIPv6
		}
	}
	tcp := corev1.ProtocolTCP
	for _, port := range svc.Spec.Ports {
		name, n := port.Name, ports[port.Name].Number
		want.Ports = append(want.Ports, discoveryv1.EndpointPort{Name: &name, Port: &n, Protocol: &tcp, AppProtocol: port.AppProtocol})
	}
	endpointSlices := c.kube.c.DiscoveryV1().EndpointSlices(svc.Namespace)
	if have != nil && have.AddressType != want.AddressType && len(activator) > 0 { // can't be changed
		if err := endpointSlices.Delete(ctx, have.Name, metav1.DeleteOptions{}); err != nil {
			return err
		}
		have = nil
	}
	if have == nil {
		_, err := endpointSlices.Create(ctx, want, metav1.CreateOptions{})
		return err
	}
	if reflect.DeepEqual(have.Ports, want.Ports) && sameEndpoints(have.Endpoints, want.Endpoints) {
		return nil
	}
	have.Ports, have.Endpoints = want.Ports, want.Endpoints
	_, err := endpointSlices.Update(ctx, have, metav1.UpdateOptions{})
	return err
}

func sameEndpoints(a, b []discoveryv1.Endpoint) bool {
	return slices.EqualFunc(a, b, func(x, y discoveryv1.Endpoint) bool {
		return slices.Equal(x.Addresses, y.Addresses) && x.TargetRef != nil && x.TargetRef.UID == y.TargetRef.UID
	})
}

// directSlices lists the endpoints of a service that aren't snooze's.
func (c *Controller) directSlices(ctx context.Context, svc *corev1.Service) ([]discoveryv1.EndpointSlice, error) {
	l, err := c.kube.c.DiscoveryV1().EndpointSlices(svc.Namespace).List(ctx, metav1.ListOptions{LabelSelector: discoveryv1.LabelServiceName + "=" + svc.Name})
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(l.Items, func(s discoveryv1.EndpointSlice) bool { return s.Labels[api.LabelManagedBy] == api.ManagedBy }), nil
}

// dropDirect removes the endpoints that still lead to the pods. Kubernetes leaves them in place when a
// service loses its selector, and then copies the old Endpoints object into yet another slice.
func (c *Controller) dropDirect(ctx context.Context, svc *corev1.Service, direct []discoveryv1.EndpointSlice) error {
	if len(direct) == 0 {
		return nil
	}
	err := c.kube.c.CoreV1().Endpoints(svc.Namespace).Delete(ctx, svc.Name, metav1.DeleteOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	for _, s := range direct {
		if err := c.deleteSlice(ctx, &s); err != nil {
			return err
		}
	}
	return nil
}

func (c *Controller) deleteSlice(ctx context.Context, s *discoveryv1.EndpointSlice) error {
	err := c.kube.c.DiscoveryV1().EndpointSlices(s.Namespace).Delete(ctx, s.Name, metav1.DeleteOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// release gives the services that no policy manages back to their pods, and clears away what is left. It
// says for which ones that failed.
func (c *Controller) release(ctx context.Context, managed map[string]bool, ours map[string]*discoveryv1.EndpointSlice) (failed map[string]bool, err error) {
	failed = map[string]bool{}
	l, err := c.kube.c.CoreV1().Services("").List(ctx, metav1.ListOptions{LabelSelector: labelManaged})
	if err != nil {
		for key := range ours { // nobody knows
			failed[key] = true
		}
		return failed, fmt.Errorf("list managed services: %w", err)
	}
	internal := map[string]*corev1.Service{} // by the name of the service it belongs to
	var back []*corev1.Service
	for i := range l.Items {
		svc := &l.Items[i]
		key := svc.Namespace + "/" + svc.Name
		if svc.Labels[labelManaged] == "internal" {
			key = svc.Namespace + "/" + ownerOf(svc)
			if !managed[key] {
				internal[key] = svc
			}
		} else if !managed[key] {
			back = append(back, svc)
		}
	}
	var errs []error
	for _, svc := range back { // first of all they lead to their pods again
		key := svc.Namespace + "/" + svc.Name
		if len(svc.Spec.Selector) > 0 {
			continue
		}
		var selector map[string]string
		if err := json.Unmarshal([]byte(svc.Annotations[annoSelector]), &selector); err != nil || len(selector) == 0 {
			if in := internal[key]; in != nil { // it had none, or it was lost: the policy's own is as good
				selector = in.Spec.Selector
			}
		}
		if err := c.patchService(ctx, svc, map[string]any{}, map[string]any{"selector": selector}); err != nil {
			errs, failed[key] = append(errs, fmt.Errorf("give back service %s: %w", key, err)), true
			continue
		}
		logf("service %s leads to its pods again", key)
	}
	for key, s := range ours {
		if !managed[key] && !failed[key] {
			if err := c.deleteSlice(ctx, s); err != nil {
				errs, failed[key] = append(errs, err), true
			}
		}
	}
	for key, in := range internal {
		if failed[key] {
			continue
		}
		if err := c.kube.c.CoreV1().Services(in.Namespace).Delete(ctx, in.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			errs, failed[key] = append(errs, err), true
		}
	}
	for _, svc := range back { // the mark last: it is how an interrupted release is found again
		if failed[svc.Namespace+"/"+svc.Name] {
			continue
		}
		errs = append(errs, c.patchService(ctx, svc, map[string]any{
			"labels": map[string]any{labelManaged: nil}, "annotations": map[string]any{annoSelector: nil}}, nil))
	}
	return failed, errors.Join(errs...)
}

// ownerOf is the name of the service that an internal service belongs to. Its own name doesn't always
// say: a long one is shortened.
func ownerOf(internal *corev1.Service) string {
	for _, o := range internal.OwnerReferences {
		if o.Kind == "Service" {
			return o.Name
		}
	}
	return strings.TrimSuffix(internal.Name, api.InternalService(""))
}

func ownedBy(svc *corev1.Service) []metav1.OwnerReference {
	return []metav1.OwnerReference{{APIVersion: "v1", Kind: "Service", Name: svc.Name, UID: svc.UID}}
}
