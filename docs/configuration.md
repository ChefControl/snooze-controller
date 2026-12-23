# Configuration

## Wake policy

One per service or set of pods, in the same namespace as the pods. `apiVersion:
snooze.chefcontrol.github.io/v1alpha1`, `kind: WakePolicy`, short name `wpol`.

| Field | Default | Meaning |
| --- | --- | --- |
| `spec.selector` | required | Which pods it covers, by label |
| `spec.service` | none | The service whose traffic goes through the activator |
| `spec.quietTime` | `20m` | How long the service must be unused before its wake request ends, at least `1s` |
| `spec.ignorePaths` | none | Web paths that never wake the machine or count as use, such as `/v1/models`. Each covers the paths below it |
| `spec.busyProbe.path`, `.port` | none | Where to ask a pod whether it is busy: `200` is busy, `204` is idle |
| `spec.busyProbe.interval` | `30s` | Time between two questions |

If two policies name the same service, the older one counts and the other gets a warning.

## Wake request

For the whole cluster. `kind: WakeRequest`, short name `wreq`. You only write manual ones:

```yaml
apiVersion: snooze.chefcontrol.github.io/v1alpha1
kind: WakeRequest
metadata:
  name: maintenance
spec:
  node: gpu-node
  because:
    manual: replacing a fan
  until: "2030-01-01T18:00:00Z" # optional
```

| Status | Meaning |
| --- | --- |
| `phase` | `Waiting` (no attempt running), `Waking`, `Ready` or `Failed` (retrying won't help) |
| `message` | Why, for example `no relay in zone site-b` |
| `lastActive` | When the reason was last seen to be true |

## Node labels and annotations

| Key | Set by | Meaning |
| --- | --- | --- |
| `snooze/enabled=true` (label) | You | Snooze may suspend this machine. With `false` it is never suspended, but still woken. Without the label, snooze leaves it alone, once a sleep that has begun is undone |
| `snooze/relay=true` (label) | You | Run a wake relay on this node. It must always be on |
| `topology.kubernetes.io/zone` (label) | You | The local network the node is on |
| `snooze/mac` | You, optional | MAC address for wake signals. Usually not needed. Wins over the one that was looked up. If it isn't valid, the machine never sleeps |
| `snooze/found-mac` | Controller | The address that was looked up |
| `snooze/boot-id` | Controller | The boot it was looked up for. Remove it to look again |
| `snooze/state` (label), `snooze/since` | Controller | `awake`, `snoozing` or `waking`, and since when |
| `snooze/blocked` | Controller | New work is held off for the last checks before a sleep |
| `snooze/keep-cordon` | Controller | It was cordoned before |
| `snooze/wake-failures`, `snooze/suspend-failures` | Controller | How many wakes or suspends in a row did nothing |

The zone may be set by the node's agent (k3s `node-label`). Set the `snooze/*` labels with `kubectl label`
instead: an agent applies its labels again at every start, which would overwrite `snooze/state`.

## Settings

Set these under `config:` in the chart's values. The defaults suit most setups.

| Variable | Default | Meaning |
| --- | --- | --- |
| **Controller** | | |
| `SNOOZE_TICK` | `5s` | Time between two passes |
| `SNOOZE_GRACE` | `1m` | A machine sleeps after this long without a wake request |
| `SNOOZE_BLOCK` | `2s` | New work is held off for at least this long before the last checks |
| `SNOOZE_SETTLE` | `45s` | A wake counts only if the machine reported this long after the suspend job was created |
| `SNOOZE_DEADLINE` | `3m` | Waking gives up after this |
| `SNOOZE_RECOVERY` | `2m` | A snoozing machine that still answers this long after its suspend job is awake |
| `SNOOZE_OFFLINE` | `1m` | An awake machine that is silent for this long is marked `snoozing` |
| `SNOOZE_LEASE_FRESHNESS` | `25s` | A machine answers if its kubelet reported within this time |
| `SNOOZE_JOB_IMAGE` | `docker.io/library/alpine:3.22` | Image of the suspend job. Needs `nsenter` |
| **Activator and relay** | | |
| `SNOOZE_REPORT` | `10s` | Time between two reports. Keep it well under 30 seconds |
| `SNOOZE_CHECK` | `500ms` | How often they look whether there is something to do |
| **Activator** | | |
| `SNOOZE_HOLD` | `3m` | How long a connection is held, and how long an upload may send nothing |
| `SNOOZE_SNIFF` | `1s` | How long to wait for a caller to speak first, on a port that doesn't say what it carries |
| **Relay** | | |
| `SNOOZE_BROADCAST` | every network of the node | Comma-separated addresses to send wake signals to |
| `SNOOZE_RESEND` | `5s` | Time between two wake signals |

The chart sets `SNOOZE_NAMESPACE`, `SNOOZE_LISTEN`, `SNOOZE_ACTIVATOR_LISTEN`, `SNOOZE_IMAGE`, `SNOOZE_NODE`
and `SNOOZE_POD` itself. Settings of version 0.3 that no longer do anything are named in the controller's
log when it starts.

## Metrics

| Metric | From | Meaning |
| --- | --- | --- |
| `snooze_state{node,state}` | Controller, port 8090 | 1 for the current state |
| `snooze_wake_requests{node}` | | How many requests name the machine |
| `snooze_problem{node,reason}`, `snooze_problem{policy,reason}` | | 1 for each standing warning |
| `snooze_snoozes_total`, `snooze_wakes_total`, `snooze_wake_failures_total` | | Completed sleeps and wakes, and wakes that gave up |
| `snooze_recoveries_total`, `snooze_repairs_total` | | Machines found awake while marked snoozing, and undone half-finished sleeps |
| `snooze_held_connections{service}` | Activator, port 8091 | Callers that wait right now |
| `snooze_holds_total{service}` | | Callers that had to wait |
| `snooze_requests_in_flight{service}` | | Web requests that wait for their answer |
| `snooze_open_flows` | | Open connections and requests to pods |

Both also serve `/healthz`, and the activator `/readyz`.

## Helm values

See [`values.yaml`](../charts/snooze-controller/values.yaml). Every value is documented there and checked by
`values.schema.json`.
