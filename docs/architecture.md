# Architecture

> **A machine is awake while at least one wake request names it. When none are left, it goes to sleep.**

This page describes how snooze works. The [design](design/README.md) explains why it is built this way.

- [The parts](#the-parts)
- [Wake requests](#wake-requests)
- [Traffic: the activator](#traffic-the-activator)
- [Busy pods](#busy-pods)
- [Waking: the relays](#waking-the-relays)
- [Going to sleep](#going-to-sleep)
- [How long it takes](#how-long-it-takes)
- [States](#states)
- [When a part is down](#when-a-part-is-down)
- [Permissions](#permissions)
- [What a workload needs](#what-a-workload-needs)

## The parts

```mermaid
flowchart TB
  caller(["Caller"])
  subgraph on["Always-on node"]
    activator["snooze-activator"]
    controller["snooze-controller"]
    relay["snooze-relay"]
  end
  subgraph off["Machine that sleeps"]
    pod["Workload pod"]
    job["Suspend job"]
  end
  caller --> activator -->|"when it is awake"| pod
  controller -.->|"are you busy?"| pod
  controller -.->|"creates when nothing needs it"| job
  relay -.->|"Wake-on-LAN"| off
```

They never talk to each other directly, only through the Kubernetes API.

| Part | Runs on | Does |
| --- | --- | --- |
| **Controller** | An always-on node, one copy | Compares the wake requests with what each machine is really doing, every 5 seconds. Asks the busy probes. Marks machines as waking and suspends them. Points managed services at the activator |
| **Activator** | An always-on node, one copy | Carries all traffic to managed services, holds it while a machine wakes, and reports when each service was last used |
| **Relay** | Every node labelled `snooze/relay=true` | Sends the wake signals on its own network |
| **MAC lookup job** | A machine, once per boot | Finds the address of its network card |
| **Suspend job** | A machine that goes to sleep | Runs `systemctl suspend`, once |

There are two images, by where they run, always released with the same version:

- **`snooze-controller`** has the controller, the activator and the relay, for the always-on nodes.
- **`snooze-node`** has what the two jobs need, for the machines that sleep: the MAC lookup, and `nsenter` to
  run the suspend on the machine itself. It is small, has no shell, and nothing else has to be pulled there.

A restart of any part loses nothing: everything that matters is on the wake requests, on the nodes, and in
small reports in snooze's own namespace.

## Wake requests

A `WakeRequest` keeps one machine awake for one reason:

```yaml
apiVersion: snooze.chefcontrol.github.io/v1alpha1
kind: WakeRequest
metadata:
  name: busy-video-encoder-7f9c-1a2b3c4d
spec:
  node: gpu-node
  because:
    pod: video/encoder-7f9c
status:
  phase: Ready
  message: the machine is awake
  lastActive: "2030-01-01T14:32:10Z"
```

Snooze creates and removes them, except for the manual ones. On every pass the controller checks each
reason again:

| Reason | Created by | Ends when |
| --- | --- | --- |
| `job` | Controller | The job completed, failed for good, was suspended or was deleted |
| `service` (traffic) | Activator | The activator has reported no use for the policy's quiet time |
| `pod` (busy) | Controller | The pod answers "idle", or doesn't run any more |
| `manual` | You | You delete it, or `spec.until` has passed |

- **Only a job that names a machine wakes it,** with `kubernetes.io/hostname` in its node selector. Any
  other job is protected once it runs on an awake machine. If its pod arrives just as the machine is
  suspended, the machine is woken again.
- **A running pod is not a reason.** A loaded model can stay in memory while its machine sleeps.
- **Being logged in is not a reason** either. Create a manual request before you work on a machine.

## Traffic: the activator

A `WakePolicy` names a service. From then on, everything that connects to that service goes through the
activator, whether the machine sleeps or not. Callers change nothing.

```mermaid
sequenceDiagram
  autonumber
  participant C as Caller
  participant A as Activator
  participant S as Controller
  participant R as Relay
  participant M as Machine
  C->>A: connects to the service
  A->>S: wake request (traffic)
  S->>R: node marked "waking"
  R-)M: Wake-on-LAN, every 5 s
  M->>S: kubelet reports in
  S->>A: node marked "awake"
  A->>M: the pod's own readiness probe, once
  A->>M: passes the held connection on
  M-->>C: answer
```

**When it lets traffic through.** The node must be marked awake and not be about to sleep, the pod must be
listed as ready, and it must pass its own readiness probe *now*. HTTP, TCP and gRPC probes are run by the
activator. A probe that runs a command in the pod can't be, so the activator waits for its result to
change after the wake, or for as long as Kubernetes would need to notice a failure. A pod without a
readiness probe has to accept a connection. If the service has several pods on the machine, they share the
work: a new connection goes to the next one in turn and stays with it. A connection is held for up to 3
minutes. After that a web request gets a `503` and anything else is closed.

**What counts as use.**

- A web request (HTTP/1 or HTTP/2) counts from start to finish, even if nothing is being sent. An idle
  connection doesn't count.
- Everything else, including WebSockets and encrypted traffic, counts when data moves in either direction.
  Such a connection can stay open while the machine sleeps. New data on it wakes the machine first.
- An upload that sends nothing for as long as a connection may be held is ended.
- If the service moves to another machine, the old one stays awake until its last answers are finished.
- Paths in the policy's `ignorePaths` never count and never wake anything. While the machine sleeps, they
  get `503 asleep` at once.

**HTTP or not?** The activator goes by the service port's `appProtocol`, or a name such as `http` or
`grpc-api`. If neither says, it looks at the first line the caller sends. If the caller says nothing for a
second, it is treated as a protocol where the server speaks first.

**Uploads.** The body of a held web request is read while its caller waits, up to 8 MiB for each and 32 MiB
together. So if the caller gives up, the request is dropped and never arrives late. That can't be noticed for
an HTTP/1 upload that doesn't fit.

**How the routing works.** The controller changes three things, and undoes them when the policy is deleted:

1. It takes the selector away from your service and keeps it in the annotation `snooze/selector`. The
   service keeps its name and address.
2. It adds an EndpointSlice `<service>-activator` that points the service at the activator.
3. It creates a second service, `<service>-snooze`, which selects the pods. The activator finds them
   there. Connecting to it directly skips snooze and never wakes a machine.

Which port of the activator belongs to which service is in the ConfigMap `snooze-ports` in snooze's
namespace. The activator goes only by that, so nobody can take over another service's port with an
EndpointSlice of their own.

> [!NOTE]
> If a tool such as Argo CD or Flux applies the service over and over, leave `spec.selector` out of its
> manifest, or tell the tool to ignore that field. Otherwise the two keep undoing each other's change.

**Limits.** Only TCP goes through the activator, so give a UDP port a service of its own. The service needs a
cluster IP, so it can't be headless, and one whose endpoints you made by hand is left alone.
Each service lives on one machine at a time. `sessionAffinity` has no effect. Web apps see the real caller in
`X-Forwarded-For`; other apps see the activator's address. If the activator is down, its services can't be
reached.

## Busy pods

Some apps answer at once and keep working in the background. With a `busyProbe` in the policy, the
controller asks each running pod every 30 seconds:

| Answer | Meaning |
| --- | --- |
| `200` | Busy: the machine stays awake |
| `204` | Idle |
| Anything else, or none within 5 seconds | Counts as busy, with the warning `BusyProbeFailed` |

It only keeps a machine awake. It never wakes one.

## Waking: the relays

The controller never sends a wake signal. It sets `snooze/state=waking` on the node, and the relay in the
same zone (`topology.kubernetes.io/zone`) sends a signal every 5 seconds until the mark is gone. One zone
is one local network, and every network works the same way, the controller's own included.

A relay renews its Lease every 10 seconds. If none in a zone has done so for 30 seconds, the controller warns
you (`CannotWake`) and lets no machine there go to sleep. A relay that can't report stops sending too,
because what it last saw may be old. A relay on a machine that can sleep itself doesn't count.

**MAC addresses** are looked up. When a machine has started (its boot ID changed), a small job on it picks
the network card that leads to the router, prefers a cable over Wi-Fi, and the controller saves the address
as `snooze/found-mac`. If you set `snooze/mac` yourself, yours is used. If it isn't a valid address, the
machine stays awake, with a warning.

## Going to sleep

```mermaid
flowchart LR
  quiet["No wake request<br/>for 1 minute"] --> block["Block: cordon it, and the<br/>activator holds new connections"]
  block --> ask["Ask everything again:<br/>requests, jobs, busy probes"]
  ask -->|"nothing"| suspend["Suspend"]
  ask -->|"something"| undo["Unblock, stay awake"]
```

The activator writes its request first and only then checks for the block. The controller blocks first and
only then reads the requests. So whichever comes first, one of them sees the other, and nothing is frozen
because it arrived at the last second. If you change the machine's labels during the last checks, for
instance to `snooze/enabled=false`, they start over.

A machine only goes to sleep if it can be woken again. It needs a zone, a MAC address and a live relay. It
also stays awake if snooze's own controller or activator runs on it.

## How long it takes

Measured on one desktop machine with a graphics card, a cable, and the default settings:

| What | Time |
| --- | --- |
| Last wake request gone → suspended | 65 to 70 s |
| Wake request → marked awake | 14 to 24 s |
| Call to a sleeping machine → answer | 24 to 26 s, also after 11 minutes of sleep, and from an LLM that was still loaded |
| The same, but called 11 s after the suspend | 44 s |

The last one is slower on purpose. A wake counts only once the suspend job can't still be running, 45 seconds
after it was created (`SNOOZE_SETTLE`). How fast a machine resumes depends on its hardware.

## States

```mermaid
stateDiagram-v2
  [*] --> awake
  awake --> snoozing: suspended, or silent for 1 m
  snoozing --> waking: a wake request names it
  waking --> awake: it reports in
  waking --> snoozing: no answer in 3 m
  snoozing --> awake: it answers by itself
```

| Transition | When | Setting |
| --- | --- | --- |
| awake → snoozing | No request for a while, and the checks above | `SNOOZE_GRACE` (1m), `SNOOZE_BLOCK` (2s) |
| awake → snoozing | It stopped answering: powered off, crashed or unplugged. Event `SnoozeStateMismatch` | `SNOOZE_OFFLINE` (1m) |
| snoozing → waking | A request names it, and it can be woken | |
| waking → awake | Its kubelet has reported since the wake began, and too late for the suspend job to still run | `SNOOZE_SETTLE` (45s) |
| waking → snoozing | No answer in time. Event `SnoozeWakeFailed` | `SNOOZE_DEADLINE` (3m) |
| snoozing → awake | It never slept, or somebody switched it on | `SNOOZE_RECOVERY` (2m) |

- **The state says what the machine does,** not whether its pods are healthy.
- **After a failed wake,** jobs and other lasting reasons are retried after 2, 4, 8 minutes and so on, up to
  an hour. A new request is tried at once. The traffic request ends, and the next caller makes a new one.
- **After a suspend that did nothing,** the next one is tried after 2, 4, 8 minutes and so on, up to an hour,
  with the warning `SuspendFailed`.
- **A machine that somebody else cordoned** is still cordoned after a sleep.
- **A machine you switch on yourself** goes back to sleep after a minute or two if nothing needs it.
- If the label says `awake` but the suspend job is still there, something else changed the label. Snooze
  then undoes the rest of the sleep (event `SnoozeRepaired`).

## When a part is down

| What | Effect |
| --- | --- |
| Controller | Nothing wakes or goes to sleep. It checks everything again when it is back |
| Activator | Managed services can't be reached, and open connections drop. Whatever was in use counts as in use until the activator is back and has reported for the whole quiet time |
| Relay | Machines in its zone stay awake. Sleeping ones can't be woken; their requests say so and wait |
| Busy probe | Its machine stays awake, with a warning |

## Permissions

Each program has its own service account.

| Program | May | May not |
| --- | --- | --- |
| Controller | Label, annotate and cordon nodes. Create and end wake requests. Read pods and jobs. Run its own jobs in its own namespace. Change services and their endpoints. Hand out the activator's ports | Read secrets. Change workloads or policies |
| Activator | Read nodes, pods, endpoints and policies. Create wake requests and write their status. Write its report | End a request. Change a node or a service |
| Relay | Read nodes. Write Leases in snooze's namespace | Anything else. It can't see pods or requests, or report for the activator |
| Suspend and lookup jobs | Nothing in the cluster. The suspend job is privileged on its machine | |

The chart creates the ClusterRole `snooze-policy-editor`. Bind it in a namespace for people who may write
its policies. Whoever can write a policy can also redirect the service it names, so treat it like the right
to change services there. Only give someone the right to create wake requests if they may keep any machine
awake.

## What a workload needs

A sleeping machine looks unreachable, and Kubernetes evicts pods from such a node after 5 minutes. These
tolerations keep them:

```yaml
spec:
  tolerations: # no tolerationSeconds: never evicted
    - {key: node.kubernetes.io/not-ready, operator: Exists, effect: NoExecute}
    - {key: node.kubernetes.io/unreachable, operator: Exists, effect: NoExecute}
```

- Give it a **readiness probe** that checks the real work, not just an open port. It decides when held
  connections go through after a wake.
- If it is reached through a service, write a **wake policy** for it.
- If it works in the background, add a small address that answers `200` or `204`, and a **busy probe**.
- If a NetworkPolicy protects it, allow connections from the `snooze-system` namespace.
- A job needs the same tolerations if it may still be waiting for the machine to wake.
