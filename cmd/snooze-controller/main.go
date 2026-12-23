// Command snooze-controller keeps machines awake while a wake request names them and
// suspends them to RAM when none does. See docs/architecture.md.
package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"snooze/controller/internal/controller"
)

func main() {
	cfg := controller.LoadConfig()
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

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	log.Printf("snooze-controller listening on %s, tick %s", cfg.Listen, cfg.Tick)
	c.Run(ctx)
	shut, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	srv.Shutdown(shut)
}
