// Package test runs snooze against a real API server: the CRDs and their validation, the permissions
// in the chart, and whole flows with a fake machine. It needs KUBEBUILDER_ASSETS (see
// docs/development.md) and is skipped without it.
package test

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"testing"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"snooze/controller/internal/api"
)

const chart = "../charts/snooze-controller"

var (
	ctx   = context.Background()
	admin *rest.Config // the cluster's admin; nil when there is no API server
)

func TestMain(m *testing.M) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		if os.Getenv("CI") != "" {
			fmt.Fprintln(os.Stderr, "KUBEBUILDER_ASSETS is not set, and in CI these tests must run")
			os.Exit(1)
		}
		fmt.Println("KUBEBUILDER_ASSETS is not set: skipping the tests against a real API server")
		os.Exit(0)
	}
	env := &envtest.Environment{CRDDirectoryPaths: []string{chart + "/files/crds"}, ErrorIfCRDPathMissing: true}
	// Only ever the throwaway API server that envtest starts, whatever the environment says.
	no := false
	env.UseExistingCluster = &no
	var err error
	if admin, err = env.Start(); err != nil {
		fmt.Fprintln(os.Stderr, "start the API server:", err)
		os.Exit(1)
	}
	admin.QPS = -1
	if os.Getenv("LOGS") == "" {
		log.SetOutput(io.Discard)
	}
	code := m.Run()
	if err := env.Stop(); err != nil {
		fmt.Fprintln(os.Stderr, "stop the API server:", err)
	}
	os.Exit(code)
}

func clients(t *testing.T, cfg *rest.Config) (kubernetes.Interface, api.Client) {
	t.Helper()
	cs, err := kubernetes.NewForConfig(cfg)
	check(t, err)
	return cs, api.Client{Dynamic: dynamicFor(cfg)}
}

func dynamicFor(cfg *rest.Config) dynamic.Interface { return dynamic.NewForConfigOrDie(cfg) }

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
