# snooze-controller

[![ci](https://github.com/ChefControl/snooze-controller/actions/workflows/ci.yml/badge.svg)](https://github.com/ChefControl/snooze-controller/actions/workflows/ci.yml)

Lets a power-hungry Kubernetes node, such as a GPU box serving an LLM, sleep when nobody uses it,
and wakes it on the next request. The node suspends to RAM instead of idling at full power. Its pods
stay where they are, so the first request after a wake only waits for the machine to resume
(typically 30 to 40 s) and nothing has to be rescheduled or reloaded.

## How it works

Every request to the node's Traefik entrypoint first passes a ForwardAuth hook into the controller.
The controller checks the API key, records the activity and, if the node is asleep, sends a
Wake-on-LAN packet; a Retry middleware holds the request until the node's pods are ready again.
When the node has been idle for a while (20 minutes by default), the controller cordons it, marks
its pods not ready through a readiness gate, and runs a one-shot Job that suspends it.
See [docs/architecture.md](docs/architecture.md).

```mermaid
flowchart TB
  client(["Client"])
  traefik["Traefik entrypoint"]
  ctrl["snooze-controller"]
  pod["LLM pod on the GPU node"]
  client -->|"1. request with API key"| traefik
  traefik -->|"2. may it pass?"| ctrl
  ctrl -.->|"3. Wake-on-LAN if asleep"| pod
  traefik -->|"4. forward when ready"| pod
```

## Install

```bash
kubectl -n snooze-system create secret generic snooze-api-keys --from-file=webui=./webui.key
helm install snooze-controller oci://ghcr.io/chefcontrol/charts/snooze-controller --version 0.3.0 \
  -n snooze-system --set traefik.wake.node=gpu-node --set auth.existingSecret=snooze-api-keys
kubectl label node gpu-node snooze/enabled=true
kubectl annotate node gpu-node snooze/mac=aa:bb:cc:dd:ee:ff
```

Then attach the two Middlewares to the entrypoint, and give the workload the `snooze/awake`
readiness gate and its tolerations ([details](docs/architecture.md#what-runs-where)). The chart's
[README](charts/snooze-controller/README.md) covers its values.

## Key configuration

| Setting | Default | |
| --- | --- | --- |
| `snooze/after` (node annotation) | `20m` | Idle time before the node sleeps |
| `snooze/stay-awake` (node annotation) | none | Daily `HH:MM-HH:MM` window that keeps it awake |
| `auth.existingSecret`, `auth.mode` | none, `enforce` | API keys: `Authorization: Bearer` or `x-api-key`; 401 without one |
| `config.SNOOZE_BROADCAST` | `255.255.255.255` | Where Wake-on-LAN packets go |

Everything else: [docs/configuration.md](docs/configuration.md).

## Docs

- [Architecture](docs/architecture.md): components, request path, state machine, API keys, what runs where
- [Configuration](docs/configuration.md): labels, annotations, environment variables, endpoints
- [Development and releases](docs/development.md): layout, tests, CI, releasing

MIT licensed.
