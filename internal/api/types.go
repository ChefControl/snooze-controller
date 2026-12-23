// Package api holds snooze's own Kubernetes objects and a small client for them.
package api

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Group is the API group of snooze's objects. It is a name under the project's own GitHub Pages
// domain, so it can't collide with anyone else's.
const (
	Group   = "snooze.chefcontrol.github.io"
	Version = "v1alpha1"
)

var (
	WakeRequests = schema.GroupVersionResource{Group: Group, Version: Version, Resource: "wakerequests"}
	WakePolicies = schema.GroupVersionResource{Group: Group, Version: Version, Resource: "wakepolicies"}
)

// WakeRequest keeps one machine awake for one reason. A machine is awake while at least one names it.
type WakeRequest struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata"`
	Spec              WakeRequestSpec   `json:"spec"`
	Status            WakeRequestStatus `json:"status,omitzero"`
}

type WakeRequestSpec struct {
	Node    string       `json:"node"`
	Because Because      `json:"because"`
	Until   *metav1.Time `json:"until,omitempty"` // manual requests only
}

// Because has exactly one field set. Objects are written "namespace/name".
type Because struct {
	Job     string `json:"job,omitempty"`
	Service string `json:"service,omitempty"` // traffic
	Pod     string `json:"pod,omitempty"`     // it answered "busy"
	Manual  string `json:"manual,omitempty"`  // your own note
}

func (b Because) String() string {
	switch {
	case b.Job != "":
		return "job " + b.Job
	case b.Service != "":
		return "traffic for " + b.Service
	case b.Pod != "":
		return "busy pod " + b.Pod
	}
	return "manual: " + b.Manual
}

type Phase string

const (
	Waiting Phase = "Waiting" // no attempt running yet
	Waking  Phase = "Waking"
	Ready   Phase = "Ready"
	Failed  Phase = "Failed" // retrying won't help
)

type WakeRequestStatus struct {
	Phase      Phase        `json:"phase,omitempty"`
	Message    string       `json:"message,omitempty"`
	LastActive *metav1.Time `json:"lastActive,omitempty"`
}

// WakePolicy says how to treat a set of pods. It never keeps a machine awake by itself.
type WakePolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata"`
	Spec              WakePolicySpec `json:"spec"`
}

// The defaults (quietTime 20m, interval 30s) are in the CRD, so every stored policy has them.
type WakePolicySpec struct {
	Selector    map[string]string `json:"selector"`
	Service     string            `json:"service,omitempty"`
	QuietTime   metav1.Duration   `json:"quietTime"`
	IgnorePaths []string          `json:"ignorePaths,omitempty"`
	BusyProbe   *BusyProbe        `json:"busyProbe,omitempty"`
}

type BusyProbe struct {
	Path     string          `json:"path"`
	Port     int             `json:"port"`
	Interval metav1.Duration `json:"interval"`
}

// Covers: the policy applies to a pod with these labels in this namespace.
func (p *WakePolicy) Covers(namespace string, l map[string]string) bool {
	return p.Namespace == namespace && len(p.Spec.Selector) > 0 && labels.SelectorFromSet(p.Spec.Selector).Matches(labels.Set(l))
}

// PolicyFor picks the policy that manages a service: the oldest, if there are several.
func PolicyFor(policies []WakePolicy, namespace, service string) *WakePolicy {
	var best *WakePolicy
	for i := range policies {
		p := &policies[i]
		if p.Namespace != namespace || p.Spec.Service != service || service == "" {
			continue
		}
		if best == nil || p.CreationTimestamp.Before(&best.CreationTimestamp) ||
			p.CreationTimestamp.Equal(&best.CreationTimestamp) && p.Name < best.Name {
			best = p
		}
	}
	return best
}

// ActiveAt is when the reason was last seen to be true. A new request counts from its creation.
func (r *WakeRequest) ActiveAt() time.Time {
	if l := r.Status.LastActive; l != nil && l.After(r.CreationTimestamp.Time) {
		return l.Time
	}
	return r.CreationTimestamp.Time
}

// NewRequest builds the request for a reason. The name follows from the machine and the reason, so
// whoever creates it, there is one request per reason.
func NewRequest(node string, b Because) *WakeRequest {
	kind, what := "job", b.Job
	switch {
	case b.Service != "":
		kind, what = "traffic", b.Service
	case b.Pod != "":
		kind, what = "busy", b.Pod
	}
	return &WakeRequest{
		TypeMeta:   metav1.TypeMeta{APIVersion: Group + "/" + Version, Kind: "WakeRequest"},
		ObjectMeta: metav1.ObjectMeta{Name: Name(kind+"-"+strings.ReplaceAll(what, "/", "-"), 63, node, kind, what)},
		Spec:       WakeRequestSpec{Node: node, Because: b},
	}
}

// Name makes an object name of at most max characters: a readable prefix, and a hash of key that
// keeps names apart that would look the same once joined or cut.
func Name(prefix string, max int, key ...string) string {
	sum := sha256.Sum256([]byte(strings.Join(key, "\x00")))
	if n := max - 9; len(prefix) > n {
		prefix = prefix[:n]
	}
	return strings.TrimRight(prefix, "-.") + "-" + hex.EncodeToString(sum[:4])
}
