# Architecture

snooze-controller lets one power-hungry node, typically a GPU machine serving an LLM, sleep
(suspend to RAM) when nobody uses it, and wakes it on the next request. Clients notice nothing
except a longer first response after a wake (typically about 30 s).

## Components

| Component | Where it runs | Role |
| --- | --- | --- |
| **Traefik entrypoint** (e.g. port 8081) | always-on node | The only way in. Two Middlewares sit on it, in this order: `snooze-wake` and `snooze-hold`. |
| **`snooze-wake`** (ForwardAuth) | Traefik | Calls the controller's `/auth` before every request. A non-2xx answer goes straight back to the client. |
| **`snooze-hold`** (Retry) | Traefik | Retries the backend connection while the node wakes (default 60 attempts, 2 s apart, 150 s at most). |
| **Controller** | always-on node, host network, port 8090 | Answers `/auth`, runs the state machine every 5 s, and sends Wake-on-LAN packets. |
| **Wake-on-LAN** | from the controller's host to the LAN | A magic packet for the node's MAC (`snooze/mac` annotation), sent to each `SNOOZE_BROADCAST` address on UDP ports 9 and 7. |
| **Suspend Job** `snooze-<node>` | the sleeping node | A one-shot privileged pod (`hostPID`, `nsenter -t 1 … systemctl suspend`) that puts the node to sleep. No retries, and it tolerates every taint, so nothing replaces it while the node sleeps. |
| **Readiness gate** `snooze/awake` | pods on the sleeping node | Pods that list this gate in `spec.readinessGates` are marked not ready before the node sleeps, and ready again only once a wake is confirmed. Traefik therefore never routes to a sleeping pod. |
| **Probe** (`snooze/probe` pod annotation) | the controller, against the pod IP | A 1-token generation (`SNOOZE_PROBE_BODY`) that must answer 200 before a node counts as awake. |

The controller runs on the host network because Wake-on-LAN packets are LAN broadcasts. That also
exposes port 8090 on every interface of its host, so the controller answers only callers on that
host: its own addresses, and `SNOOZE_ALLOW_CIDRS`, normally the pod subnet where Traefik runs.
Everyone else gets 403.

```mermaid
flowchart LR
  client([Client]) -->|":8081"| traefik
  subgraph always-on node
    traefik[Traefik<br/>snooze-wake → snooze-hold]
    ctrl[snooze-controller<br/>host network :8090]
  end
  subgraph sleeping node
    pod[LLM pod<br/>readiness gate snooze/awake]
    job[Suspend Job<br/>systemctl suspend]
  end
  traefik -->|"ForwardAuth /auth"| ctrl
  traefik -->|"Service → ready pods"| pod
  ctrl -->|"Wake-on-LAN broadcast"| pod
  ctrl -->|"Kubernetes API: labels, gates, Job"| job
  ctrl -->|"open connections, /metrics"| traefik
```

## Request path

```mermaid
sequenceDiagram
  participant C as Client
  participant T as Traefik
  participant S as Controller /auth
  participant N as Node / pod
  C->>T: POST /v1/chat/completions
  T->>S: ForwardAuth (original headers)
  alt missing or wrong API key
    S-->>T: 401
    T-->>C: 401 (nothing counted, no wake)
  else no-wake path (/v1/models …) while not awake
    S-->>T: 503 "asleep"
    T-->>C: 503 at once
  else accepted
    S->>S: record activity; if snoozing, ask for a wake
    S-->>N: Wake-on-LAN packet (if snoozing)
    S-->>T: 200
    T->>N: forward; snooze-hold retries until the pod is ready (≤150 s)
    N-->>C: response
  end
```

`/auth` always answers at once. The waiting happens in Traefik's Retry middleware, not in the
controller.

## State machine

Each node with the label `snooze/enabled` has a state in its `snooze/state` label. The controller
keeps no state of its own that matters: the label, the `snooze/since` annotation (when the state
was entered) and the suspend Job say where a node stands, so a restart carries on from there.
In memory it keeps only the last activity time (losing it delays a snooze) and pending wake
requests (the next request makes a new one).

```mermaid
stateDiagram-v2
  direction LR
  [*] --> awake
  awake --> snoozing: idle ≥ snooze/after (20m)<br/>and nothing holds it awake
  snoozing --> waking: a request arrived after snooze/since
  snoozing --> awake: Recover. Answering, Job ≥ 2m old,<br/>probe OK (never slept, or woke by itself)
  waking --> awake: answering, Job ≥ 45s old, probe OK
  waking --> snoozing: no success 3m after the wake started<br/>(event SnoozeWakeFailed)
  waking --> waking: resend a packet every 5s
```

**awake → snoozing** happens when all of these hold:
- `snooze/enabled=true`;
- the node is answering: `Ready`, and its kubelet Lease was renewed in the last 25 s;
- it is outside its `snooze/stay-awake` window (`HH:MM-HH:MM`, in `SNOOZE_TZ`);
- no Job pods from other namespaces are running on it;
- Traefik's metrics are readable and show no open connections on the entrypoint;
- the last activity is at least `snooze/after` ago (default `SNOOZE_DEFAULT_AFTER`, 20m).

Activity is any accepted `/auth` request outside the no-wake paths, plus any open connection on the
entrypoint at a tick, so a long streaming answer keeps the node awake.

The steps run label first and Job last, so a crash at any point leaves a state the machine
recovers from:
1. set `snooze/state=snoozing` and `snooze/since`;
2. cordon the node;
3. set the `snooze/awake` gate to False on its pods;
4. add the node condition `MaintenanceInProgress` (reason `Snoozing`);
5. create the suspend Job.

**waking → awake** runs the steps in the opposite order: delete the Job (so it can never run
again), open the gates, uncordon, clear the condition, set `snooze/state=awake`. The idle clock then
starts again from the wake.

**Timeouts** (all configurable, see [configuration](configuration.md)):

| Setting | Default | Meaning |
| --- | --- | --- |
| `SNOOZE_SETTLE` | 45s | A node counts as awake only this long after the suspend Job was created, so it isn't seen as answering in the seconds before it actually sleeps. |
| `SNOOZE_DEADLINE` | 3m | Waking gives up after this; the next request tries again. |
| `SNOOZE_RECOVERY` | 2m | A node still answering this long after its Job was created never slept, so it goes back to awake. |
| `SNOOZE_RESEND` | 5s | Wake packets are resent this often while waking. |
| `SNOOZE_TICK` | 5s | Reconcile interval; a request asking for a wake triggers one at once. |

Every state has a way back to awake, and a node whose label is missing or unknown is treated as
awake.

## API keys

With `SNOOZE_KEYS_DIR` set (the chart's `auth.existingSecret`), `/auth` checks a key before anything
else, so a request without a valid key never counts as activity and never wakes the node.

- **Where keys come from:** a directory, normally a mounted Secret with one entry per client. The
  file name is the key's name and the content is the key. The directory is re-read every 10 s, so
  adding or revoking a client needs no restart. If the directory becomes unreadable, the last good
  set is kept.
- **What clients send:** `Authorization: Bearer <key>` (OpenAI-style clients) or
  `x-api-key: <key>` (Anthropic-style clients). Traefik's ForwardAuth passes the original headers
  on to `/auth`.
- **How keys are compared:** the presented key is hashed with SHA-256 and compared in constant
  time with every stored key's hash, without stopping at a match. Timing therefore reveals neither
  a key nor its length.
- **Modes:** `SNOOZE_AUTH_MODE=enforce` answers 401 with a JSON error. `log` lets the request
  through and logs `would refuse …`, which is useful while moving clients to keys.
- **What is visible:** keys are never logged. Logs show the method, path, `X-Forwarded-For` and
  user agent of refused requests. `/metrics` counts `snooze_auth_requests_total{key,result}`, where
  `key` is the key's name and `result` is `accepted`, `missing` or `unknown`.
- **Which paths:** every path needs a key, the no-wake paths included.

## What runs where

| Always-on node (e.g. a Raspberry Pi control plane) | Sleeping node (e.g. a GPU PC) |
| --- | --- |
| Traefik with the entrypoint and both Middlewares | The workload (e.g. an LLM server), with the `snooze/awake` readiness gate and a `snooze/probe` annotation |
| snooze-controller (Deployment, 1 replica, host network) | The suspend Job, only while snoozing |
| The API-key Secret, mounted into the controller | Wake-on-LAN enabled in firmware and on the NIC |

A sleeping node goes `NotReady`/unreachable, and Kubernetes would normally evict its pods after
5 minutes. The workload stays bound because it tolerates that forever. When the node wakes, the
same pods carry on, with the model still loaded in memory. A workload needs:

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

The node needs `snooze/enabled=true` (label) and `snooze/mac=<MAC>` (annotation).
