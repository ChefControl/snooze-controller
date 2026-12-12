# snooze-controller

A small Kubernetes controller that lets a power-hungry node (say, a GPU box running an LLM server)
sleep when nobody is using it and wakes it up on the next request.

- **Suspend when idle.** It watches Traefik's request metrics for the `snooze` entrypoint. A node
  labelled `snooze/enabled=true` that has seen no traffic for `snooze/after` (default 20m) is
  cordoned and suspended to RAM by a short-lived Job.
- **Wake on request.** Traefik calls the controller's `/auth` endpoint as a ForwardAuth middleware.
  If the node is asleep, the controller sends Wake-on-LAN packets to the MAC in the node's
  `snooze/mac` annotation and holds the request until the node's pods are ready and a probe
  (a 1-token generation against the URL in each pod's `snooze/probe` annotation) succeeds.
- **Stateless.** Where each node stands lives in the `snooze/state` label, the `snooze/since`
  annotation and the snooze Job, so a restart carries on from there.
- **Locked down.** It answers only callers on its own host (its own addresses) and in
  `SNOOZE_ALLOW_CIDRS`, normally the local pod subnet where Traefik runs.

It runs with host networking (Wake-on-LAN packets are LAN broadcasts) on an always-on node,
and listens on `:8090` (`/auth`, `/metrics`, `/healthz`).

## Image

```
ghcr.io/chefcontrol/snooze-controller
```

Multi-arch (`linux/arm64`, `linux/amd64`), distroless, non-root. Tags: `X.Y.Z` and `X.Y` from
`vX.Y.Z` git tags, `main`, and `sha-<commit>`. Pin by digest in manifests.

## Configuration

All settings are environment variables:

| Variable | Default | Meaning |
|---|---|---|
| `SNOOZE_NAMESPACE` | `snooze-system` | Namespace for the suspend Jobs |
| `SNOOZE_LISTEN` | `:8090` | HTTP listen address |
| `SNOOZE_TZ` | `UTC` | Time zone for stay-awake windows |
| `SNOOZE_DEFAULT_AFTER` | `20m` | Idle time before a node is suspended |
| `SNOOZE_NO_WAKE_PATHS` | `/health,/healthz,/v1/models` | Paths that never wake a sleeping node |
| `SNOOZE_BROADCAST` | `255.255.255.255` | Comma-separated Wake-on-LAN broadcast addresses |
| `SNOOZE_RESEND` | `5s` | How often to resend wake packets |
| `SNOOZE_SETTLE` / `SNOOZE_DEADLINE` / `SNOOZE_RECOVERY` | `45s` / `3m` / `2m` | Wake and suspend timing |
| `SNOOZE_TRAEFIK_METRICS` | `http://traefik-metrics.kube-system.svc.cluster.local:9100/metrics` | Traefik metrics URL |
| `SNOOZE_ENTRYPOINT` | `snooze` | Traefik entrypoint whose traffic counts as activity |
| `SNOOZE_JOB_IMAGE` | `docker.io/library/alpine:3.22` | Image for the suspend Job |
| `SNOOZE_PROBE_BODY` / `SNOOZE_PROBE_TIMEOUT` | 1-token chat request / `60s` | Readiness probe after a wake |
| `SNOOZE_ALLOW_CIDRS` | `10.42.0.0/24` | Extra source ranges allowed to call the controller |

## Development

```
go vet ./...
go test ./...
docker buildx build --platform linux/arm64,linux/amd64 -t snooze-controller:dev .
```

CI (`.github/workflows/ci.yml`) runs gofmt, vet and tests on every pull request and push, and
publishes the image to GHCR on pushes to `main` and on `v*` tags.

## License

MIT
