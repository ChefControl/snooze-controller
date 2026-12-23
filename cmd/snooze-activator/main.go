// Command snooze-activator carries all traffic to the managed services and holds it while a machine
// wakes up. See docs/architecture.md.
package main

import (
	"log"
	"net/http"
	"time"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	"snooze/controller/internal/activator"
	"snooze/controller/internal/boot"
)

func main() {
	rc := boot.Cluster()
	rc.QPS, rc.Burst = 50, 100
	cs, err := kubernetes.NewForConfig(rc)
	if err != nil {
		log.Fatal(err)
	}
	dyn, err := dynamic.NewForConfig(rc)
	if err != nil {
		log.Fatal(err)
	}
	a := activator.New(activator.Config{
		Namespace:   boot.Env("SNOOZE_NAMESPACE", "snooze-system"),
		Name:        boot.Env("SNOOZE_POD", "snooze-activator"),
		Hold:        boot.EnvDur("SNOOZE_HOLD", "3m"),
		ReportEvery: boot.EnvDur("SNOOZE_REPORT", "10s"),
		Check:       boot.EnvDur("SNOOZE_CHECK", "500ms"),
		Sniff:       boot.EnvDur("SNOOZE_SNIFF", "1s"),
	}, cs, dyn)
	srv := &http.Server{Addr: boot.Env("SNOOZE_ACTIVATOR_LISTEN", ":8091"), Handler: a.Handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() { log.Fatal(srv.ListenAndServe()) }()
	ctx, stop := boot.Context()
	defer stop()
	a.Run(ctx)
}
