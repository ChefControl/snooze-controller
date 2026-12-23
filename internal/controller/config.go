package controller

import (
	"net/netip"
	"time"

	"snooze/controller/internal/access"
	"snooze/controller/internal/boot"
)

const (
	annoAfter      = "snooze/after"
	annoFailures   = "snooze/wake-failures"
	annoKeepCordon = "snooze/keep-cordon" // it was cordoned before snooze blocked it
	annoProbe      = "snooze/probe"
	gateAwake      = "snooze/awake"
	condMaint      = "MaintenanceInProgress"
	reasonSnoozing = "Snoozing"
)

type Config struct {
	Namespace      string
	Listen         string
	Tick           time.Duration
	DefaultAfter   time.Duration
	NoWakePaths    []string
	Timing         Timing
	Image          string // snooze's own, for the MAC lookup job
	MetricsURL     string
	Entrypoint     string
	JobImage       string
	LeaseFreshness time.Duration
	ProbeBody      string
	ProbeTimeout   time.Duration
	AllowCIDRs     []netip.Prefix // besides the host's own addresses, who may call the controller
}

func LoadConfig() Config {
	return Config{
		Namespace:    boot.Env("SNOOZE_NAMESPACE", "snooze-system"),
		Listen:       boot.Env("SNOOZE_LISTEN", ":8090"),
		Tick:         boot.EnvDur("SNOOZE_TICK", "5s"),
		DefaultAfter: boot.EnvDur("SNOOZE_DEFAULT_AFTER", "20m"),
		NoWakePaths:  boot.Split(boot.Env("SNOOZE_NO_WAKE_PATHS", "/health,/healthz,/v1/models")),
		Timing: Timing{
			Grace:    boot.EnvDur("SNOOZE_GRACE", "1m"),
			Block:    boot.EnvDur("SNOOZE_BLOCK", "2s"),
			Settle:   boot.EnvDur("SNOOZE_SETTLE", "45s"),
			Deadline: boot.EnvDur("SNOOZE_DEADLINE", "3m"),
			Recovery: boot.EnvDur("SNOOZE_RECOVERY", "2m"),
			Offline:  boot.EnvDur("SNOOZE_OFFLINE", "1m"),
		},
		Image:          boot.Env("SNOOZE_IMAGE", "ghcr.io/chefcontrol/snooze-controller:latest"),
		MetricsURL:     boot.Env("SNOOZE_TRAEFIK_METRICS", "http://traefik-metrics.kube-system.svc.cluster.local:9100/metrics"),
		Entrypoint:     boot.Env("SNOOZE_ENTRYPOINT", "snooze"),
		JobImage:       boot.Env("SNOOZE_JOB_IMAGE", "docker.io/library/alpine:3.22"),
		LeaseFreshness: boot.EnvDur("SNOOZE_LEASE_FRESHNESS", "25s"),
		ProbeBody:      boot.Env("SNOOZE_PROBE_BODY", `{"messages":[{"role":"user","content":"hi"}],"max_tokens":1}`),
		ProbeTimeout:   boot.EnvDur("SNOOZE_PROBE_TIMEOUT", "60s"),
		AllowCIDRs:     access.ParsePrefixes(boot.Split(boot.Env("SNOOZE_ALLOW_CIDRS", "10.42.0.0/24"))),
	}
}
