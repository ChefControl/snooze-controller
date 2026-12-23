package api

import corev1 "k8s.io/api/core/v1"

// Labels and annotations that more than one of snooze's programs reads.
const (
	LabelEnabled = "snooze/enabled" // on a machine: "true" lets snooze suspend it
	LabelState   = "snooze/state"   // on a machine: awake, snoozing or waking, written by the controller
	LabelRelay   = "snooze/relay"   // on an always-on node: "true" runs a relay there. Also on the relays' Leases
	LabelZone    = "topology.kubernetes.io/zone"

	AnnoSince    = "snooze/since"     // when the machine entered its state
	AnnoBlocked  = "snooze/blocked"   // set while the controller makes sure that nothing needs the machine
	AnnoMAC      = "snooze/mac"       // set by hand; wins over the found one
	AnnoFoundMAC = "snooze/found-mac" // written by the controller after a lookup

	// On the EndpointSlices that lead a managed service to the activator, and on the internal services.
	LabelManagedBy = "endpointslice.kubernetes.io/managed-by"
	ManagedBy      = "snooze-controller"

	ActivatorLease = "snooze-activator" // the activator's reports

	StateAwake    = "awake"
	StateSnoozing = "snoozing"
	StateWaking   = "waking"
)

// MAC is the address to wake a machine with, given its annotations.
func MAC(annotations map[string]string) string {
	if m := annotations[AnnoMAC]; m != "" {
		return m
	}
	return annotations[AnnoFoundMAC]
}

// InternalService is the name of the second service of a managed one. The activator finds the pods
// through it. Callers that use it skip snooze.
func InternalService(service string) string {
	if n := service + "-snooze"; len(n) <= 63 {
		return n
	}
	return Name(service, 63, service)
}

// Over: all containers of the pod have ended for good. Such a pod can stay listed for a long time, for
// example after an eviction.
func Over(p *corev1.Pod) bool {
	return p.Status.Phase == corev1.PodFailed || p.Status.Phase == corev1.PodSucceeded
}
