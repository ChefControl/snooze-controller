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
- **API keys.** With `SNOOZE_KEYS_DIR` set, every request through the entrypoint needs a key, as
  `Authorization: Bearer <key>` (OpenAI clients) or `x-api-key: <key>` (Anthropic clients). A
  missing or wrong key gets 401 before it counts as activity, so it never wakes the node. Keys are
  files in a directory, normally a mounted Secret with one entry per client: the file name is the
  key's name, so one client can be revoked alone, and changes are picked up within 10 s. Keys are
  compared in constant time and never logged; logs and `/metrics` show only their names.
  `SNOOZE_AUTH_MODE=log` lets every request through and logs the ones it would refuse, for rolling
  keys out to clients.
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

## Helm chart

```
oci://ghcr.io/chefcontrol/charts/snooze-controller
```

Published from `charts/snooze-controller` on every `vX.Y.Z` tag, with the same version as the image.
It installs the controller, its RBAC and ConfigMap, and the two Traefik Middlewares (`snooze-wake`,
`snooze-hold`) to attach to the entrypoint that serves the sleeping node. API keys stay out of it:
create the Secret yourself and name it in `auth.existingSecret`.

```bash
kubectl -n snooze-system create secret generic snooze-api-keys \
  --from-file=webui=./webui.key --from-file=cli=./cli.key
helm install snooze-controller oci://ghcr.io/chefcontrol/charts/snooze-controller --version 0.3.0 \
  -n snooze-system --set traefik.wake.node=gpu-node --set auth.existingSecret=snooze-api-keys \
  --set nodeSelector.kubernetes\.io/hostname=control-plane-node
```

See `values.yaml` for the rest (image digest pin, `config` for any `SNOOZE_*` setting, `auth.mode`).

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
| `SNOOZE_KEYS_DIR` | (none) | Directory of API keys, one file per key; unset: no keys checked |
| `SNOOZE_AUTH_MODE` | `enforce` | `enforce` (401 without a valid key) or `log` (let through, log it) |

## Development

```
go vet ./...
go test ./...
docker buildx build --platform linux/arm64,linux/amd64 -t snooze-controller:dev .
```

CI (`.github/workflows/ci.yml`) runs gofmt, vet, tests and a chart lint on every pull request and
push, publishes the image to GHCR on pushes to `main` and on `v*` tags, and the chart on `v*` tags.

## License

MIT
