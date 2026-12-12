# Development and releases

## Layout

```
cmd/snooze-controller/     main: config, Kubernetes client, HTTP server
internal/controller/       state machine (machine.go), reconcile loop, /auth and /metrics, Kubernetes helpers
internal/access/           source allowlist and API keys
internal/traefik/          open connections from Traefik's metrics
internal/wol/              Wake-on-LAN packets
charts/snooze-controller/  Helm chart
docs/                      architecture, operations, configuration, this file
```

`Decide` in `internal/controller/machine.go` is the whole state machine as a pure function of an
`Observation`, so most behaviour is tested without a cluster.

## Build and test

```bash
go vet ./...
go test -race ./...
helm lint charts/snooze-controller --strict --set traefik.wake.node=example
docker buildx build --platform linux/arm64,linux/amd64 -t snooze-controller:dev .
```

Run it against a cluster from a workstation with `KUBECONFIG` set; it then uses that file instead of
the in-cluster service account.

## CI and releases

`.github/workflows/ci.yml`:

| Trigger | Jobs |
| --- | --- |
| Pull request, push | `test`: gofmt, vet, race tests, chart lint and render |
| Push to `main` | plus `image`: multi-arch image `ghcr.io/chefcontrol/snooze-controller:main` and `:sha-<commit>` |
| Tag `vX.Y.Z` | plus image tags `X.Y.Z` and `X.Y`, then `chart`: `oci://ghcr.io/chefcontrol/charts/snooze-controller:X.Y.Z` (chart version and appVersion from the tag) |

To release, tag `main` and push the tag:

```bash
git tag -a v0.4.0 -m "snooze-controller 0.4.0" && git push origin v0.4.0
```

Then pin the new image digest (`docker buildx imagetools inspect ghcr.io/chefcontrol/snooze-controller:0.4.0`)
in your values as `image.digest`, together with the chart version.
