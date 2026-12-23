# Architecture

snooze-controller lets one power-hungry node, typically a GPU machine serving an LLM, suspend to
RAM when nobody uses it, and wakes it on the next request. Its pods stay bound to it while it
sleeps, so a wake only waits for the machine to resume (typically 30 to 40 s): nothing is
rescheduled and no model is reloaded.

- [At a glance](#at-a-glance)
- [Waking up: the request path](#waking-up-the-request-path)
- [Going to sleep](#going-to-sleep)
- [State machine](#state-machine)
- [API keys](#api-keys)
- [What a workload needs](#what-a-workload-needs)

## At a glance

```mermaid
flowchart TB
  client(["Client"])
  subgraph on["Always-on node"]
    traefik["Traefik entrypoint"]
    ctrl["snooze-controller"]
    secret[("API-key Secret")]
  end
  subgraph off["Sleeping node"]
    pod["Workload pod"]
    job["Suspend Job"]
  end
  client --> traefik
  traefik -->|"ForwardAuth /auth"| ctrl
  secret -.->|mounted| ctrl
  traefik -->|"forward when ready"| pod
  ctrl -.->|"Wake-on-LAN"| off
  ctrl -.->|"creates when idle"| job
```

| Component | Runs on | Role |
| --- | --- | --- |
| Traefik entrypoint | always-on node | The only way in. Two Middlewares sit on it, in this order: `snooze-wake` (ForwardAuth to the controller; a non-2xx answer goes straight back to the client) and `snooze-hold` (Retry: holds requests while the node wakes, 60 × 2 s, 150 s at most). |
| snooze-controller | always-on node, host network | Answers `/auth`, reconciles every 5 s, and sends Wake-on-LAN packets. It uses the host network because those packets are LAN broadcasts. For the same reason it answers only callers on its own host and in `SNOOZE_ALLOW_CIDRS` (Traefik's pod subnet); everyone else gets 403. |
| Wake-on-LAN | controller host → LAN | A magic packet for the node's `snooze/mac`, sent to each `SNOOZE_BROADCAST` address on UDP ports 9 and 7. |
| Suspend Job `snooze-NODE` | sleeping node | A one-shot privileged pod (`hostPID`, `nsenter -t 1 … systemctl suspend`). It never retries and tolerates every taint, so nothing replaces it while the node sleeps. |
| Readiness gate `snooze/awake` | workload pods | Set to False before the node sleeps and True after a confirmed wake, so Traefik never routes to a sleeping pod. |
| Probe `snooze/probe` | controller → pod IP | A 1-token generation that must answer 200 before a wake counts. |

The controller keeps no state that matters. Each node's `snooze/state` label, its `snooze/since`
annotation and the suspend Job say where it stands, so a restart carries on from there. Only the
last activity time and pending wake requests live in memory: losing the first delays the next
snooze, and the next request repeats the second.

## Waking up: the request path

Every request first goes to `/auth`, which decides at once:

```mermaid
flowchart TD
  req(["Request on the entrypoint"]) --> key{"Valid API key?"}
  key -->|no| deny["401<br/>no wake"]
  key -->|yes| nowake{"No-wake path,<br/>node not awake?"}
  nowake -->|yes| busy["503 at once"]
  nowake -->|no| ok["200<br/>wake if asleep"]
```

The no-wake paths (`SNOOZE_NO_WAKE_PATHS`: `/health`, `/healthz`, `/v1/models`) let clients poll
without waking anything. When the node sleeps, an accepted request goes like this:

```mermaid
sequenceDiagram
  autonumber
  participant C as Client
  participant T as Traefik
  participant S as snooze-controller
  participant N as Sleeping node
  C->>T: POST /v1/chat/completions (API key)
  T->>S: ForwardAuth /auth
  S-)N: Wake-on-LAN packet
  S-->>T: 200, let it through
  rect rgba(127, 127, 127, 0.12)
    Note over T,N: snooze-hold retries the backend, up to 150 s
    N->>N: resume from RAM
    S->>N: probe the pod (1-token generation)
    S->>N: open the readiness gate
  end
  T->>N: forward the request
  N-->>C: response
```

`/auth` never blocks; the waiting happens in Traefik. While the node is waking, the controller
resends a packet every 5 s.

## Going to sleep

Every 5 s the controller checks each node with `snooze/enabled=true`. It suspends one when all of
these hold:

- the node is answering: `Ready`, and its kubelet Lease was renewed in the last 25 s;
- the last activity was at least `snooze/after` ago (default 20m). Activity is an accepted request,
  or any connection still open on the entrypoint, so a long streamed answer counts;
- it is outside its `snooze/stay-awake` window;
- no Job pods from other namespaces are running on it;
- Traefik's metrics could be read (when in doubt, it stays awake).

```mermaid
sequenceDiagram
  participant S as snooze-controller
  participant K as Kubernetes API
  participant N as Sleeping node
  Note over S: idle for 20m, nothing holds it awake
  S->>K: label snooze/state=snoozing
  S->>K: cordon the node
  S->>K: readiness gate snooze/awake = False
  Note right of K: Traefik stops routing to the pods
  S->>K: node condition MaintenanceInProgress
  S->>K: create Job snooze-NODE
  K->>N: run the Job (privileged, hostPID)
  N->>N: systemctl suspend
  Note over N: asleep, pods kept in RAM
```

The label is written first and the Job last, so a crash at any step leaves a state the controller
recovers from. Waking undoes the steps in reverse: delete the Job (so it can never run twice), open
the gates, uncordon, clear the condition, and set the label to `awake`.

## State machine

```mermaid
stateDiagram-v2
  [*] --> awake
  awake --> snoozing: idle for 20m
  snoozing --> waking: request arrives
  waking --> awake: probe OK
  waking --> snoozing: no answer in 3m
  snoozing --> awake: never slept
  awake --> snoozing: silent for 1m
```

| Transition | When | Setting |
| --- | --- | --- |
| awake → snoozing | Idle long enough and nothing holds it awake (see above). | `snooze/after`, `SNOOZE_DEFAULT_AFTER` (20m) |
| awake → snoozing | It stopped answering without being suspended: powered off, crashed, or booted into another OS. Event `SnoozeStateMismatch`; the next request wakes it. | `SNOOZE_OFFLINE` (1m) |
| snoozing → waking | An accepted request arrived after the node went to sleep. | |
| waking → awake | The node answers, its Job is old enough that it really slept, and the probe returns 200. | `SNOOZE_SETTLE` (45s) |
| waking → snoozing | No success in time. Event `SnoozeWakeFailed`; the next request tries again. | `SNOOZE_DEADLINE` (3m) |
| snoozing → awake | Still answering well after the Job started: it never slept, or woke by itself. | `SNOOZE_RECOVERY` (2m) |

Every state has a way back to awake, and a missing or unknown label counts as awake.

The controller also checks on every pass that `awake` is true. A node that stops answering for
`SNOOZE_OFFLINE` is set to `snoozing` and its readiness gates close. It is not cordoned, since
nothing was suspended and Kubernetes already taints a node that is down. If it comes back by itself,
it returns to `awake` once the probe passes. The time is counted from when this controller first saw
it silent, so restarting the controller or the API server doesn't mark a healthy node.

If the label says `awake` while the Snooze Job or
the `MaintenanceInProgress` condition is still there, something changed the label behind its back,
for example a node agent re-applying labels at boot. A node that answers is then repaired with the
same steps as a wake (event `SnoozeRepaired`). One that doesn't is set back to `snoozing`, so a
request wakes it (event `SnoozeStateMismatch`).

## API keys

With `auth.existingSecret` set in the chart (`SNOOZE_KEYS_DIR` for the binary), the key check comes
before anything else in `/auth`.

- **Keys:** a Secret with one entry per client. The entry name is the key's name and the value is
  the key. It is re-read every 10 s, so adding or revoking a client needs no restart.
- **Sending:** clients send `Authorization: Bearer <key>` or `x-api-key: <key>`. ForwardAuth passes
  the original headers to `/auth`.
- **Comparing:** the presented key is hashed with SHA-256 and compared in constant time with every
  stored hash, without stopping at a match.
- **Visibility:** keys are never logged. Refusals are logged with method, path, `X-Forwarded-For`
  and user agent. `/metrics` counts `snooze_auth_requests_total{key,result}`, where `key` is a key's
  name and `result` is `accepted`, `missing` or `unknown`.
- **Rollout:** `auth.mode: log` lets requests through and logs `would refuse …`, for moving
  clients over before you switch to `enforce`.

## What a workload needs

A sleeping node becomes unreachable, and Kubernetes would normally evict its pods after 5 minutes.
The workload stays bound because it tolerates that indefinitely:

```yaml
# Deployment pod template
metadata:
  annotations:
    snooze/probe: "http://:8080/v1/chat/completions"   # the pod IP is filled in
spec:
  readinessGates:
    - conditionType: snooze/awake          # not ready while snoozing, ready after a confirmed wake
  tolerations:                             # no tolerationSeconds: never evicted while asleep
    - {key: node.kubernetes.io/not-ready, operator: Exists, effect: NoExecute}
    - {key: node.kubernetes.io/unreachable, operator: Exists, effect: NoExecute}
```

The node needs the label `snooze/enabled=true`, the annotation `snooze/mac=<MAC>`, and
Wake-on-LAN enabled in its firmware and on its network card.
