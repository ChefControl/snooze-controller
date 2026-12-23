// Command snooze-controller keeps machines awake while a wake request names them and
// suspends them to RAM when none does. See docs/architecture.md.
package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"time"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	"snooze/controller/internal/boot"
	"snooze/controller/internal/controller"
)

func main() {
	cfg := controller.LoadConfig()
	rc := boot.Cluster()
	for name, why := range controller.Dropped {
		if os.Getenv(name) != "" {
			log.Printf("%s no longer does anything: %s", name, why)
		}
	}
	rc.QPS, rc.Burst = 50, 100
	cs, err := kubernetes.NewForConfig(rc)
	if err != nil {
		log.Fatal(err)
	}
	dyn, err := dynamic.NewForConfig(rc)
	if err != nil {
		log.Fatal(err)
	}
	c := controller.New(cfg, cs, dyn)

	srv := &http.Server{Addr: cfg.Listen, Handler: c.Handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	ctx, stop := boot.Context()
	defer stop()
	log.Printf("snooze-controller listening on %s, tick %s", cfg.Listen, cfg.Tick)
	c.Run(ctx)
	shut, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	srv.Shutdown(shut)
}
