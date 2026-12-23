// Package boot is what snooze's programs share when they start: settings from the environment, the
// connection to the cluster, and stopping on a signal.
package boot

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

func Env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func EnvDur(k, def string) time.Duration {
	d, err := time.ParseDuration(Env(k, def))
	if err != nil {
		log.Fatalf("%s: %v", k, err)
	}
	return d
}

// Split reads a comma-separated list.
func Split(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// Cluster connects with the pod's service account, or with KUBECONFIG when that is set.
func Cluster() *rest.Config {
	var rc *rest.Config
	var err error
	if kc := os.Getenv("KUBECONFIG"); kc != "" {
		rc, err = clientcmd.BuildConfigFromFlags("", kc)
	} else {
		rc, err = rest.InClusterConfig()
	}
	if err != nil {
		log.Fatal(err)
	}
	return rc
}

// Context ends when the program is asked to stop.
func Context() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
}
