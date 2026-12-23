package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"reflect"
	"slices"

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
	ours, used := map[string]*discoveryv1.EndpointSlice{}, map[int32]bool{}
	for i := range slicesList.Items {
		s := &slicesList.Items[i]
		ours[s.Namespace+"/"+s.Labels[discoveryv1.LabelServiceName]] = s
		for _, p := range s.Ports {
			used[*p.Port] = true
		}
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
		managed[key] = true
		problem, err := c.manage(ctx, p, ours[key], used, activator)
		if err != nil {
			errs = append(errs, fmt.Errorf("service %s: %w", key, err)) // the others go on
			continue
		}
		c.warnPolicy(ctx, p, problem)
	}
	return errors.Join(append(errs, c.release(ctx, managed, ours))...)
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

// manage leads one service to the activator. It returns a problem that a person has to solve.
func (c *Controller) manage(ctx context.Context, p *api.WakePolicy, slice *discoveryv1.EndpointSlice, used map[int32]bool, activator []discoveryv1.Endpoint) (problem string, err error) {
	services := c.kube.c.CoreV1().Services(p.Namespace)
	svc, err := services.Get(ctx, p.Spec.Service, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return "there is no service " + p.Spec.Service, nil
	}
	if err != nil {
		return "", err
	}
	if svc.Labels[labelManaged] == "internal" {
		return svc.Name + " is an internal service of snooze", nil
	}
	if svc.Spec.Type == corev1.ServiceTypeExternalName || svc.Spec.ClusterIP == corev1.ClusterIPNone {
		return "service " + svc.Name + " has no cluster IP, so its traffic can't go through the activator", nil
	}
	for _, port := range svc.Spec.Ports {
		if port.Protocol != "" && port.Protocol != corev1.ProtocolTCP {
			problem = fmt.Sprintf("port %d of service %s is %s; only TCP goes through the activator", port.Port, svc.Name, port.Protocol)
		}
	}
	if conflict, err := c.internalService(ctx, p, svc); err != nil || conflict != "" {
		return conflict, err
	}
	if len(activator) == 0 && svc.Labels[labelManaged] == "" {
		return "the activator isn't ready, so the service still leads to its pods directly", nil
	}
	if err := c.activatorSlice(ctx, svc, slice, used, activator); err != nil {
		return problem, err
	}
	if len(svc.Spec.Selector) > 0 || svc.Labels[labelManaged] == "" {
		meta := map[string]any{"labels": map[string]string{labelManaged: "true"}}
		if len(svc.Spec.Selector) > 0 {
			old, _ := json.Marshal(svc.Spec.Selector)
			meta["annotations"] = map[string]string{annoSelector: string(old)}
		}
		body, _ := json.Marshal(map[string]any{"metadata": meta, "spec": map[string]any{"selector": nil}})
		if _, err := services.Patch(ctx, svc.Name, types.MergePatchType, body, metav1.PatchOptions{}); err != nil {
			return problem, err
		}
		logf("service %s/%s now leads to the activator", svc.Namespace, svc.Name)
	}
	return problem, c.dropDirect(ctx, svc)
}

// internalService keeps the second service, which selects the pods the policy covers.
func (c *Controller) internalService(ctx context.Context, p *api.WakePolicy, svc *corev1.Service) (conflict string, err error) {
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
		_, err = services.Create(ctx, want, metav1.CreateOptions{})
		return "", err
	}
	if err != nil {
		return "", err
	}
	if have.Labels[labelManaged] != "internal" {
		return fmt.Sprintf("a service called %s exists already, and isn't snooze's", want.Name), nil
	}
	if reflect.DeepEqual(have.Spec.Selector, want.Spec.Selector) && reflect.DeepEqual(have.Spec.Ports, want.Spec.Ports) {
		return "", nil
	}
	have.Spec.Selector, have.Spec.Ports = want.Spec.Selector, want.Spec.Ports
	_, err = services.Update(ctx, have, metav1.UpdateOptions{})
	return "", err
}

// activatorSlice points the service at the activator. The slice is also where the activator reads
// which port it has to listen on for which service, so a port keeps its number once it has one.
func (c *Controller) activatorSlice(ctx context.Context, svc *corev1.Service, have *discoveryv1.EndpointSlice, used map[int32]bool, activator []discoveryv1.Endpoint) error {
	number := map[string]int32{}
	if have != nil {
		for _, p := range have.Ports {
			number[*p.Name] = *p.Port
		}
	}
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
		if port.Protocol != "" && port.Protocol != tcp {
			continue
		}
		n, ok := number[port.Name]
		if !ok {
			for n = firstPort; used[n]; n++ {
			}
			if n > lastPort {
				return fmt.Errorf("no port is left on the activator")
			}
			used[n] = true
		}
		name := port.Name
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

// dropDirect removes the endpoints that still lead to the pods. Kubernetes leaves them in place when a
// service loses its selector, and then copies the old Endpoints object into yet another slice.
func (c *Controller) dropDirect(ctx context.Context, svc *corev1.Service) error {
	endpointSlices := c.kube.c.DiscoveryV1().EndpointSlices(svc.Namespace)
	l, err := endpointSlices.List(ctx, metav1.ListOptions{LabelSelector: discoveryv1.LabelServiceName + "=" + svc.Name})
	if err != nil {
		return err
	}
	for _, s := range l.Items {
		if s.Labels[api.LabelManagedBy] == api.ManagedBy {
			continue
		}
		err := c.kube.c.CoreV1().Endpoints(svc.Namespace).Delete(ctx, svc.Name, metav1.DeleteOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		if err := endpointSlices.Delete(ctx, s.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

// release gives the services without a policy back to their pods.
func (c *Controller) release(ctx context.Context, managed map[string]bool, ours map[string]*discoveryv1.EndpointSlice) error {
	l, err := c.kube.c.CoreV1().Services("").List(ctx, metav1.ListOptions{LabelSelector: labelManaged + "=true"})
	if err != nil {
		return fmt.Errorf("list managed services: %w", err)
	}
	for _, svc := range l.Items {
		key := svc.Namespace + "/" + svc.Name
		if managed[key] {
			continue
		}
		spec := map[string]any{}
		if old := svc.Annotations[annoSelector]; old != "" && len(svc.Spec.Selector) == 0 {
			var selector map[string]string
			if err := json.Unmarshal([]byte(old), &selector); err != nil {
				logf("service %s: unreadable %s, its selector must be set by hand: %v", key, annoSelector, err)
			} else {
				spec["selector"] = selector
			}
		}
		// The service last: its label is how an interrupted release is found again.
		if s := ours[key]; s != nil {
			if err := c.kube.c.DiscoveryV1().EndpointSlices(s.Namespace).Delete(ctx, s.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
		services := c.kube.c.CoreV1().Services(svc.Namespace)
		if in, err := services.Get(ctx, api.InternalService(svc.Name), metav1.GetOptions{}); err == nil && in.Labels[labelManaged] == "internal" {
			if err := services.Delete(ctx, in.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
		body, _ := json.Marshal(map[string]any{"spec": spec, "metadata": map[string]any{
			"labels": map[string]any{labelManaged: nil}, "annotations": map[string]any{annoSelector: nil}}})
		if _, err := services.Patch(ctx, svc.Name, types.MergePatchType, body, metav1.PatchOptions{}); err != nil {
			return err
		}
		logf("service %s leads to its pods again", key)
	}
	return nil
}

func ownedBy(svc *corev1.Service) []metav1.OwnerReference {
	return []metav1.OwnerReference{{APIVersion: "v1", Kind: "Service", Name: svc.Name, UID: svc.UID}}
}
