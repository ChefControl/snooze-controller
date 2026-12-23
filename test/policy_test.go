package test

import (
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/yaml"

	"snooze/controller/internal/api"
)

func createPolicy(c api.Client, ns, name, spec string) (*unstructured.Unstructured, error) {
	u := &unstructured.Unstructured{}
	if err := yaml.Unmarshal([]byte("spec:\n"+spec), &u.Object); err != nil {
		return nil, err
	}
	u.SetAPIVersion(api.Group + "/" + api.Version)
	u.SetKind("WakePolicy")
	u.SetName(name)
	return c.Dynamic.Resource(api.WakePolicies).Namespace(ns).Create(ctx, u, metav1.CreateOptions{})
}

func namespace(t *testing.T, name string) {
	t.Helper()
	cs, _ := clients(t, admin)
	_, err := cs.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}, metav1.CreateOptions{})
	check(t, err)
}

func TestWakePolicyValidation(t *testing.T) {
	_, c := clients(t, admin)
	namespace(t, "policies")
	for name, tc := range map[string]struct{ spec, want string }{
		"full": {`
  selector: {app: encoder}
  service: encoder
  quietTime: 1h30m
  ignorePaths: [/health]
  busyProbe: {path: /busy, port: 8080, interval: 10s}`, ""},
		"no-selector":    {"  service: encoder", "spec.selector"},
		"empty-selector": {"  selector: {}", "spec.selector"},
		"bad-time":       {"  selector: {app: a}\n  quietTime: 20 minutes", "spec.quietTime"},
		"time-too-long":  {"  selector: {app: a}\n  quietTime: 9999999999h", "spec.quietTime"},
		"time-too-short": {"  selector: {app: a}\n  quietTime: 0s", "spec.quietTime"},
		"busy-too-often": {"  selector: {app: a}\n  busyProbe: {path: /, port: 80, interval: 10ms}", "spec.busyProbe.interval"},
		"bad-path":       {"  selector: {app: a}\n  ignorePaths: [health]", "spec.ignorePaths"},
		"bad-port":       {"  selector: {app: a}\n  busyProbe: {path: /, port: 0}", "spec.busyProbe.port"},
	} {
		_, err := createPolicy(c, "policies", name, tc.spec)
		if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
			t.Errorf("%s: got %v, want an error about %q", name, err, tc.want)
		}
	}

	// The defaults are filled in.
	u, err := createPolicy(c, "policies", "short", "  selector: {app: encoder}\n  busyProbe: {path: /busy, port: 8080}")
	check(t, err)
	p, err := api.From[api.WakePolicy](u)
	check(t, err)
	if p.Spec.QuietTime.Duration != 20*time.Minute || p.Spec.BusyProbe.Interval.Duration != 30*time.Second {
		t.Errorf("defaults: %+v, %+v", p.Spec, p.Spec.BusyProbe)
	}
	for _, name := range []string{"short", "full"} {
		check(t, c.Dynamic.Resource(api.WakePolicies).Namespace("policies").Delete(ctx, name, metav1.DeleteOptions{}))
	}
}
