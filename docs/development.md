# Development and releases

## Layout

```
cmd/snooze-controller/     decides: one pass every few seconds over all machines
cmd/snooze-activator/      carries and holds traffic
cmd/snooze-relay/          sends wake signals
cmd/snooze-lookup/         finds a machine's MAC address
internal/api/              WakeRequest and WakePolicy, and a small client for them
internal/controller/       the state machine (machine.go), the pass, the reasons, the services
internal/activator/        the proxy (proxy.go), when it opens (service.go), readiness (ready.go), reports
internal/relay/, wol/, netcard/, boot/
charts/snooze-controller/  Helm chart, with the CRDs in files/crds/
test/                      tests against a real API server
test/kind/                 the whole thing in a throwaway cluster
docs/                      these pages, and the design
```

Two places hold most of the logic. `Decide` in `internal/controller/machine.go` is the whole state machine as
a pure function. `tryOpen` in `internal/activator/service.go` is everything that has to be true before
traffic goes through.

The CRDs are written by hand, next to the Go types in `internal/api/types.go`. They are chart templates
rather than in Helm's `crds/` directory, because Helm never updates what is in there.

## Build and test

```bash
go vet ./...
go test -race ./...
helm lint charts/snooze-controller --strict
```

The tests in `test/` start a real API server, with the chart's permissions and a fake machine. They are
**skipped** unless `KUBEBUILDER_ASSETS` says where it is (in CI that is an error), and they never touch a cluster of yours:

```bash
go install sigs.k8s.io/controller-runtime/tools/setup-envtest@release-0.25
export KUBEBUILDER_ASSETS="$(setup-envtest use -p path 1.37.x)"
go test -race ./test            # LOGS=1 and -v show what the programs log
```

With Go, Docker, kind, kubectl and Helm, `test/kind/run.sh` runs everything in a throwaway cluster with its own
name and kubeconfig. There, "suspending" the worker only stops its kubelet, and a real wake signal starts it again.

What no test covers is real hardware: the suspend itself, the network card, and drivers after a resume. After a
change to any of those, [try a real machine](operations.md#try-a-machine). The chart in the repository carries the
version of an older release, so when you install from a checkout, set `image.tag` to a version with your change. It
counts for both images.

## CI and releases

`.github/workflows/ci.yml`:

| Trigger | Jobs |
| --- | --- |
| Pull request, push | `test`: gofmt, vet, race tests, chart lint and render. `kind`: `test/kind/run.sh` |
| Push to `main` | plus `image`: the multi-arch images `ghcr.io/chefcontrol/snooze-controller` and `ghcr.io/chefcontrol/snooze-node`, both as `:main` and `:sha-<commit>` |
| Tag `vX.Y.Z` | plus image tags `X.Y.Z` and `X.Y`, then `chart`: `oci://ghcr.io/chefcontrol/charts/snooze-controller:X.Y.Z` (chart version and appVersion from the tag) |

To release, tag `main` and push the tag:

```bash
git tag -a vX.Y.Z -m "snooze-controller X.Y.Z" && git push origin vX.Y.Z
```

Then pin both new images in your values, together with the chart version. `docker buildx imagetools inspect
ghcr.io/chefcontrol/snooze-controller:X.Y.Z` prints the one for `image.digest`, and the same with `snooze-node` the
one for `nodeImage.digest`.

GitHub makes a new package private. After the first push of an image, set it to public once, in the package's
settings on GitHub. Otherwise machines can't pull it, and so never sleep.
