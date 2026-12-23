package test

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"snooze/controller/internal/controller"
)

var chartArgs = []string{"--set", "traefik.wake.node=x"}

func controllerConfig(t *testing.T) controller.Config {
	s := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})) // Traefik's metrics
	t.Cleanup(s.Close)
	return controller.Config{Namespace: system, Tick: 100 * time.Millisecond, DefaultAfter: time.Minute, Timing: fast,
		JobImage: "suspend", Image: "snooze", LeaseFreshness: time.Second, MetricsURL: s.URL}
}
