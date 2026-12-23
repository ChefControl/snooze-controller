package controller

import (
	"net/netip"
	"os"
	"strings"
	"time"
	_ "time/tzdata" // the image has no zoneinfo

	"snooze/controller/internal/access"
)

const (
	labelEnabled   = "snooze/enabled"
	labelState     = "snooze/state"
	annoAfter      = "snooze/after"
	annoStayAwake  = "snooze/stay-awake"
	annoSince      = "snooze/since"
	annoMAC        = "snooze/mac"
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
	Location       *time.Location
	NoWakePaths    []string
	ResendEvery    time.Duration
	Timing         Timing
	Broadcasts     []string
	MetricsURL     string
	Entrypoint     string
	JobImage       string
	LeaseFreshness time.Duration
	ProbeBody      string
	ProbeTimeout   time.Duration
	AllowCIDRs     []netip.Prefix // besides the host's own addresses, who may call the controller
	KeysDir        string         // API keys, one file per key; empty: no keys are checked
	AuthMode       string         // authEnforce or authLog
}

const (
	authEnforce = "enforce" // a request without a valid key gets 401
	authLog     = "log"     // it is let through and logged, for rolling keys out
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envDur(k, def string) time.Duration {
	d, err := time.ParseDuration(env(k, def))
	if err != nil {
		panic(k + ": " + err.Error())
	}
	return d
}

func split(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func LoadConfig() Config {
	loc, err := time.LoadLocation(env("SNOOZE_TZ", "UTC"))
	if err != nil {
		panic(err)
	}
	return Config{
		Namespace:    env("SNOOZE_NAMESPACE", "snooze-system"),
		Listen:       env("SNOOZE_LISTEN", ":8090"),
		Tick:         envDur("SNOOZE_TICK", "5s"),
		DefaultAfter: envDur("SNOOZE_DEFAULT_AFTER", "20m"),
		Location:     loc,
		NoWakePaths:  split(env("SNOOZE_NO_WAKE_PATHS", "/health,/healthz,/v1/models")),
		ResendEvery:  envDur("SNOOZE_RESEND", "5s"),
		Timing: Timing{
			Settle:   envDur("SNOOZE_SETTLE", "45s"),
			Deadline: envDur("SNOOZE_DEADLINE", "3m"),
			Recovery: envDur("SNOOZE_RECOVERY", "2m"),
			Offline:  envDur("SNOOZE_OFFLINE", "1m"),
		},
		Broadcasts:     split(env("SNOOZE_BROADCAST", "255.255.255.255")),
		MetricsURL:     env("SNOOZE_TRAEFIK_METRICS", "http://traefik-metrics.kube-system.svc.cluster.local:9100/metrics"),
		Entrypoint:     env("SNOOZE_ENTRYPOINT", "snooze"),
		JobImage:       env("SNOOZE_JOB_IMAGE", "docker.io/library/alpine:3.22"),
		LeaseFreshness: envDur("SNOOZE_LEASE_FRESHNESS", "25s"),
		ProbeBody:      env("SNOOZE_PROBE_BODY", `{"messages":[{"role":"user","content":"hi"}],"max_tokens":1}`),
		ProbeTimeout:   envDur("SNOOZE_PROBE_TIMEOUT", "60s"),
		AllowCIDRs:     access.ParsePrefixes(split(env("SNOOZE_ALLOW_CIDRS", "10.42.0.0/24"))),
		KeysDir:        env("SNOOZE_KEYS_DIR", ""),
		AuthMode:       authMode(env("SNOOZE_AUTH_MODE", authEnforce)),
	}
}

func authMode(s string) string {
	if s != authEnforce && s != authLog {
		panic("SNOOZE_AUTH_MODE: want enforce or log, got " + s)
	}
	return s
}
