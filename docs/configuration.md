# Configuration

## Node labels and annotations

| On | Key | Meaning |
| --- | --- | --- |
| Node | `snooze/enabled=true` (label) | Let the controller suspend this node. `false` keeps it awake. |
| Node | `snooze/mac` | MAC address for Wake-on-LAN, e.g. `aa:bb:cc:dd:ee:ff`. |
| Node | `snooze/after` | Idle time before suspending, e.g. `20m` (default `SNOOZE_DEFAULT_AFTER`). |
| Node | `snooze/stay-awake` | Daily window that keeps the node awake, `HH:MM-HH:MM` in `SNOOZE_TZ`; it may cross midnight. |
| Node | `snooze/state` (label), `snooze/since` | Written by the controller: `awake`, `snoozing` or `waking`, and when that started. |
| Pod | `readinessGates: [{conditionType: snooze/awake}]` | The controller holds the pod not-ready while the node sleeps. |
| Pod | `snooze/probe` | URL of a 1-token generation, with the host left empty (`http://:8080/v1/chat/completions`); must answer 200 before a wake counts. |

Set these with `kubectl label` and `kubectl annotate`, not through the node agent's own labels (k3s
`node-label`, kubelet `--node-labels`). The agent re-applies those every time it starts, so after a
resume or reboot it would overwrite `snooze/state` and `snooze/enabled` with stale values.

## Environment variables

The chart sets these from `config:` in its values; `SNOOZE_NAMESPACE`, `SNOOZE_LISTEN`,
`SNOOZE_KEYS_DIR` and `SNOOZE_AUTH_MODE` come from the release and `auth:`.

| Variable | Default | Meaning |
| --- | --- | --- |
| `SNOOZE_NAMESPACE` | `snooze-system` | Namespace of the suspend Jobs |
| `SNOOZE_LISTEN` | `:8090` | HTTP listen address |
| `SNOOZE_TZ` | `UTC` | Time zone for `snooze/stay-awake` |
| `SNOOZE_TICK` | `5s` | Reconcile interval |
| `SNOOZE_DEFAULT_AFTER` | `20m` | Idle time before a node is suspended |
| `SNOOZE_NO_WAKE_PATHS` | `/health,/healthz,/v1/models` | Paths that never wake a node: 503 at once while it sleeps, and not counted as activity |
| `SNOOZE_BROADCAST` | `255.255.255.255` | Comma-separated Wake-on-LAN broadcast addresses |
| `SNOOZE_RESEND` | `5s` | Wake packet interval while waking |
| `SNOOZE_SETTLE` | `45s` | Minimum age of the suspend Job before a wake can complete |
| `SNOOZE_DEADLINE` | `3m` | Waking gives up after this |
| `SNOOZE_RECOVERY` | `2m` | A snoozing node still answering this long after its Job was created goes back to awake |
| `SNOOZE_OFFLINE` | `1m` | An awake node that stops answering for this long is set to `snoozing`, so a request can wake it |
| `SNOOZE_LEASE_FRESHNESS` | `25s` | A node is answering only if its kubelet Lease is newer than this |
| `SNOOZE_TRAEFIK_METRICS` | `http://traefik-metrics.kube-system.svc.cluster.local:9100/metrics` | Traefik's Prometheus endpoint |
| `SNOOZE_ENTRYPOINT` | `snooze` | Entrypoint whose open connections count as activity |
| `SNOOZE_JOB_IMAGE` | `docker.io/library/alpine:3.22` | Image of the suspend Job (needs `nsenter`) |
| `SNOOZE_PROBE_BODY` | 1-token chat request | Body of the wake probe |
| `SNOOZE_PROBE_TIMEOUT` | `60s` | Probe timeout |
| `SNOOZE_ALLOW_CIDRS` | `10.42.0.0/24` | Source ranges, besides the host's own addresses, allowed to call the controller |
| `SNOOZE_KEYS_DIR` | (none) | Directory of API keys, one file per key; unset: no keys checked |
| `SNOOZE_AUTH_MODE` | `enforce` | `enforce` (401 without a valid key) or `log` (let through, log it) |

## Endpoints (port 8090, local callers only)

| Path | Use |
| --- | --- |
| `/auth?node=<node>` | Traefik ForwardAuth target |
| `/metrics` | Prometheus: snoozes, wakes, wake failures, recoveries, repairs, state per node, `snooze_auth_requests_total{key,result}` |
| `/healthz` | Liveness and readiness |

## Helm values

See [`charts/snooze-controller/values.yaml`](../charts/snooze-controller/values.yaml); every value
is documented there and checked by `values.schema.json`.
