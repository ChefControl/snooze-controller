package controller

import (
	"time"

	"snooze/controller/internal/boot"
)

const (
	annoFailures   = "snooze/wake-failures"
	annoKeepCordon = "snooze/keep-cordon" // it was cordoned before snooze blocked it
	annoSuspends   = "snooze/suspend-failures"
	gateAwake      = "snooze/awake"
	condMaint      = "MaintenanceInProgress"
	reasonSnoozing = "Snoozing"
)

type Config struct {
	Namespace      string
	Listen         string
	Tick           time.Duration
	Timing         Timing
	NodeImage      string // for the jobs that run on a machine: suspend and MAC lookup
	LeaseFreshness time.Duration
}

// Dropped lists the settings of version 0.3 that no longer do anything, and what replaced them.
var Dropped = map[string]string{
	"SNOOZE_TZ":              "a scheduled job or a manual wake request replaces the daily window",
	"SNOOZE_DEFAULT_AFTER":   "each wake policy has a quietTime",
	"SNOOZE_NO_WAKE_PATHS":   "each wake policy has ignorePaths",
	"SNOOZE_TRAEFIK_METRICS": "the activator sees the traffic itself",
	"SNOOZE_ENTRYPOINT":      "the activator sees the traffic itself",
	"SNOOZE_PROBE_BODY":      "the pod's own readiness probe is used",
	"SNOOZE_PROBE_TIMEOUT":   "the pod's own readiness probe is used",
	"SNOOZE_ALLOW_CIDRS":     "nothing calls the controller any more",
	"SNOOZE_KEYS_DIR":        "API keys are no longer checked",
	"SNOOZE_AUTH_MODE":       "API keys are no longer checked",
	"SNOOZE_JOB_IMAGE":       "the suspend job runs from the chart's nodeImage",
}

func LoadConfig() Config {
	return Config{
		Namespace: boot.Env("SNOOZE_NAMESPACE", "snooze-system"),
		Listen:    boot.Env("SNOOZE_LISTEN", ":8090"),
		Tick:      boot.EnvDur("SNOOZE_TICK", "5s"),
		Timing: Timing{
			Grace:    boot.EnvDur("SNOOZE_GRACE", "1m"),
			Block:    boot.EnvDur("SNOOZE_BLOCK", "2s"),
			Settle:   boot.EnvDur("SNOOZE_SETTLE", "45s"),
			Deadline: boot.EnvDur("SNOOZE_DEADLINE", "3m"),
			Recovery: boot.EnvDur("SNOOZE_RECOVERY", "2m"),
			Offline:  boot.EnvDur("SNOOZE_OFFLINE", "1m"),
		},
		NodeImage:      boot.Env("SNOOZE_NODE_IMAGE", "ghcr.io/chefcontrol/snooze-node:latest"),
		LeaseFreshness: boot.EnvDur("SNOOZE_LEASE_FRESHNESS", "25s"),
	}
}
