# snooze-controller

[![ci](https://github.com/ChefControl/snooze-controller/actions/workflows/ci.yml/badge.svg)](https://github.com/ChefControl/snooze-controller/actions/workflows/ci.yml)

Lets power-hungry Kubernetes nodes, such as a GPU machine, sleep until something needs them. A sleeping
node is suspended to RAM, and its pods stay where they are. When a request, a job or you need it, snooze
wakes it, and nothing has to be rescheduled or reloaded. On the machine we measured, that takes
[under half a minute](docs/architecture.md#how-long-it-takes).

> **A machine is awake while at least one wake request names it. When none are left, it goes to sleep.**

## How it works

```mermaid
flowchart LR
  caller(["Caller"]) --> activator["Activator"]
  activator -->|"passes on, or holds<br/>while the machine wakes"| pod["Pod on the machine"]
  activator -.->|"in use"| request[("Wake requests")]
  job(["Jobs, busy pods, you"]) -.-> request
  request -.-> controller["Controller"]
  controller -.->|"marks it as waking"| relay["Wake relay"]
  relay -.->|"Wake-on-LAN"| pod
  controller -.->|"nothing needs it: suspend"| pod
```

| Reason to be awake | Starts when | Ends when |
| --- | --- | --- |
| **Traffic** | A connection arrives for a service on the machine. It is held until the machine is awake | The service was unused for its quiet time (20 minutes unless you change it) |
| **Job** | A job names the machine in its node selector, or runs on it | The job is over |
| **Busy pod** | A pod answers "busy" when asked | It answers "idle" |
| **Manual** | You create a wake request | You delete it, or its end time passes |

Apps never call snooze. [Architecture](docs/architecture.md) explains each part, and the
[design](docs/design/README.md) has the reasons behind it.

**Needs:** an always-on node on the same network as each machine that sleeps, and Wake-on-LAN enabled
on those machines. Coming from version 0.3? See the [upgrade guide](docs/operations.md#upgrading-from-03).

## Install

```bash
helm install snooze-controller oci://ghcr.io/chefcontrol/charts/snooze-controller \
  -n snooze-system --create-namespace --set nodeSelector."kubernetes\.io/hostname"=always-on-node

kubectl label node always-on-node gpu-node topology.kubernetes.io/zone=site-a  # one zone is one local network
kubectl label node always-on-node snooze/relay=true                            # sends the wake signals there
kubectl label node gpu-node snooze/enabled=true                                # may sleep
```

Then write a policy for each service that should wake the machine:

```yaml
apiVersion: snooze.chefcontrol.github.io/v1alpha1
kind: WakePolicy
metadata:
  name: encoder
  namespace: video
spec:
  selector: {app: encoder}
  service: encoder
  quietTime: 20m
  busyProbe: {path: /busy, port: 8080}  # optional, for apps that work in the background
```

Its pods also need two tolerations, so Kubernetes doesn't evict them while the machine sleeps:
[what a workload needs](docs/architecture.md#what-a-workload-needs). Then
[try the machine once](docs/operations.md#try-a-machine) while you are next to it.

> [!CAUTION]
> Snooze doesn't check who is calling. Anything that reaches a managed service can wake its machine. Put
> a login or key check in front before you open one to the internet.

## Docs

- [Architecture](docs/architecture.md): the parts, the path of a connection, going to sleep, states, permissions
- [Operations](docs/operations.md): status, everyday commands, upgrading, troubleshooting
- [Configuration](docs/configuration.md): wake policies and requests, labels, settings, metrics
- [Development and releases](docs/development.md): layout, tests, CI, releasing
- [Helm chart](charts/snooze-controller/README.md): values
- [Design](docs/design/README.md): why it works this way

MIT licensed.
