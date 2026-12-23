# Snooze design: wake requests

Machines sleep until something needs them, stay awake for as long as it does, and then go back to sleep.

> [!IMPORTANT]
> **A machine is awake while at least one wake request names it. When none are left, it goes to sleep.**

All six steps are built. For how snooze works in detail, see [Architecture](../architecture.md). Where the code differs from this design, [Built differently](#built-differently) says how and why. The parts that need real hardware at a second site are [still open](#still-open).

- **Generic.** The core knows machines and wake requests. It knows nothing about LLMs.
- **No guessed durations.** A request lasts as long as the reason behind it is true.
- **Apps stay clean.** They never call snooze. At most, an app answers one question: are you busy?
- **Deciding and waking are separate.** The controller only decides. A relay on each network does the waking.
- **Reality wins.** States follow what a machine is actually doing, not what the controller last did to it.

**Contents:** [The whole picture](#the-whole-picture) · [Two objects](#the-two-objects) · [Four reasons](#four-reasons-to-be-awake) · [Activator](#the-activator) · [Busy probe](#the-busy-probe) · [Start to finish](#from-start-to-finish) · [Relays](#wake-relays) · [Sleeping safely](#going-to-sleep-safely) · [States](#the-states) · [What runs where](#what-runs-where) · [Failures](#when-something-fails) · [Access](#who-can-do-what) · [Build order](#build-order) · [Moving over](#moving-over-from-version-03) · [Built differently](#built-differently) · [Still open](#still-open) · [All fields](#appendix-all-fields)

## The whole picture

<p>
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/overview-dark.svg">
  <img src="img/overview-light.svg" alt="Traffic, jobs, busy pods and manual requests lead to wake requests. The controller reads those and the wake policies, and marks machines as waking. A relay at each site sends the wake signal." width="100%">
</picture>
</p>

## The two objects

<table>
<tr><th width="440">Wake request</th><th width="440">Wake policy</th></tr>
<tr><td valign="top">

"Keep this machine awake now, for this reason."

```yaml
kind: WakeRequest
spec:
  node: gpu-node
  because:
    pod: video/encoder-7f9c
status:
  phase: Ready
  lastActive: 14:32:10
```

Created and removed by snooze, except for a manual one. Lives as long as its reason.

</td><td valign="top">

"This is how to treat these pods."

```yaml
kind: WakePolicy
spec:
  selector:
    app: encoder
  service: encoder
  quietTime: 20m
  busyProbe:
    path: /busy
    port: 8080
```

Written once by you, and kept with your other configuration. Picks pods by label.

</td></tr>
</table>

They stay separate because they have different authors, lifetimes and permissions. A policy never keeps a machine awake by itself. It only tells the controller when to create a request. Every field is listed in the [appendix](#appendix-all-fields).

## Four reasons to be awake

| Reason | The request starts when | It ends when |
|---|---|---|
| **Job** | A job names the machine in its node selector, or any job starts on it while it's awake | The job completes, fails for good or is deleted |
| **Traffic** | A connection arrives for a service on the machine | The activator has seen no use for the policy's quiet time |
| **Busy pod** | A pod answers "busy" to its probe | The pod answers "idle" |
| **Manual** | You create it, for maintenance or anything else | You delete it, or at an end time you chose |

On every pass, the controller checks that each request's reason is still true and removes the ones that aren't. There's nothing to renew, and a restart loses nothing.

- **Only a job that names a machine can wake it.** Other jobs never wake one by surprise, but if they land on an awake machine they're protected until they finish.
- **A running pod is not a reason.** A large model can stay loaded in memory all day, and its machine still sleeps when nobody uses it. Snooze's own jobs don't count either.
- **One request per reason.** A hundred connections to one service share a single request.
- **Schedules and webhooks need nothing special.** They start a job, and the job gets its request.
- **Quiet time isn't a guess about work.** It's how long to stay warm for a likely next request. Too short only costs a wake of about 30 to 40 seconds.

## The activator

All traffic to a managed service passes through the activator, whether the machine is asleep or awake. That's how it can hold connections, and also know when a service has gone quiet.

<p>
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/activator-dark.svg">
  <img src="img/activator-light.svg" alt="Callers connect to the activator, which passes traffic to the pod or holds it while the machine is asleep. It tells the controller whether the service is in use." width="100%">
</picture>
</p>

| Machine | The activator | Wake request |
|---|---|---|
| Asleep | Holds the connection | Created at once |
| Awake, in use | Passes traffic through | Kept |
| Awake, quiet | Waits for the policy's quiet time | Ended after it |

### When it lets traffic through after a wake

Right after a wake, Kubernetes can still show a pod as ready from before it slept. So the activator checks three things, in order:

1. **The machine is awake.** The controller says so only after the machine has reported in since the wake.
2. **The pod is listed as ready** behind the internal service.
3. **The pod passes its own readiness probe now.** The activator runs the probe already in the pod's settings once, so there's nothing new to set up.

Then it passes on every held connection. It holds a connection for up to 3 minutes, the same limit as a wake, and then closes it. A caller may give up sooner. A probe that runs a command inside the pod can't be run from outside, so for those it waits for one fresh result from Kubernetes.

### What counts as in use

- **Web requests:** any request still waiting for its answer, even if nothing is being sent. An idle connection left open doesn't count.
- **Everything else,** such as databases and WebSockets: data moving in either direction. Encrypted traffic counts this way too, because the activator can't see inside it.
- **Ignored paths don't count.** Some apps check a service all day, as chat apps do with an LLM's model list. A policy can list such paths. They never wake a machine or keep it awake, and get a quick "asleep" answer while it sleeps.

### How traffic is routed

Each managed service has two Kubernetes Services. Callers use the normal one, which always leads to the activator. A second, internal one is how the activator finds the pods. Connecting straight to the internal one skips snooze, so it never wakes a machine.

For now, each managed service lives on one machine. If a service ran on several, snooze would also have to choose which one to wake.

> [!NOTE]
> **The cost** is an extra hop through the always-on node for every connection, usually a few milliseconds at most on a local network. If the activator is down, its services can't be reached, even on an awake machine.

## The busy probe

Some apps answer a request at once and keep working in the background. From outside they look idle.

<p>
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/busy-probe-dark.svg">
  <img src="img/busy-probe-light.svg" alt="Without a busy probe, the machine sleeps while the app is still working. With one, it stays awake until the work is done." width="100%">
</picture>
</p>

The probe works like Kubernetes' own health probes. The app offers a small address, and the controller asks it every 30 seconds while the machine is awake.

| Answer | Meaning | Result |
|---|---|---|
| `200` | Busy | The machine stays awake |
| `204` | Idle | The pod's request ends |
| Error or no answer | Unknown | Treated as busy, with a warning |
| Pod isn't running | No work to protect | The pod's request ends |

A probe only keeps a machine awake. It never wakes one, because a sleeping app can't answer. It's optional, and jobs don't need it.

**What doesn't need it:** a web request that stays open until the work is done, because the activator already sees it. A database-style connection that stays silent for longer than the quiet time does need it.

## From start to finish

Someone uploads a video while the GPU node is asleep. Encoding takes 45 minutes in the background.

<p>
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/timeline-dark.svg">
  <img src="img/timeline-light.svg" alt="A traffic request lasts from 14:00 to 14:21 and a busy request from 14:01 to 14:46. The machine sleeps at about 14:47." width="100%">
</picture>
</p>

| Time | Who | What happens |
|---|---|---|
| 14:00:00 | Activator | Holds the connection and creates a request because of **traffic** |
| 14:00:00 | Controller | Marks the machine `waking` |
| 14:00:00 | Site A relay | Sees the mark and sends the wake signal every 5 seconds |
| 14:00:35 | Machine | Resumes, with its pods still in memory. The activator passes the connection on |
| 14:01:00 | App | Replies "upload received" and starts encoding |
| 14:01:05 | Controller | The probe says busy, so it creates a second request because of the **busy pod** |
| 14:21:00 | Controller | The activator reports 20 quiet minutes, so the traffic request ends. The busy request keeps the machine awake |
| 14:46:00 | App | Finishes encoding. Its next answer is idle, so the busy request ends |
| 14:47:30 | Controller | No requests for 1 minute. It runs the last checks and suspends the machine |

## Wake relays

The controller never sends a wake signal, not even to a machine on its own network. It writes down that a machine should wake, and that network's relay acts on it. Every network works the same way.

<p>
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/relay-dark.svg">
  <img src="img/relay-light.svg" alt="The controller marks a machine as waking. The relay sees the mark and sends wake signals every 5 seconds until the machine reports ready." width="100%">
</picture>
</p>

### How a relay knows its machines

Every node, including the one the relay runs on, has Kubernetes' own zone label. One zone is one local network:

```yaml
topology.kubernetes.io/zone: site-b
```

The relay reads the zone of its own node and acts on sleeping machines in the same zone, so it needs no settings or list of machines. Set the label when the node is installed. In k3s, that's a `node-label` line in its configuration.

You choose where relays run by labelling an always-on node `snooze/relay=true`.

### How it learns each MAC address

The wake signal is addressed to a machine's network card by its MAC address. Kubernetes doesn't record that, so the controller looks it up:

1. **A machine starts up.** Kubernetes reports a new boot ID for it. Waking from sleep keeps the old one, so nothing runs then.
2. **Once the machine is ready,** the controller runs a lookup job on it, once per boot ID.
3. **The job picks the card.** It ignores virtual ones, takes those that lead to the router, and prefers a cable over Wi-Fi.
4. **The controller saves the address** on the node as `snooze/found-mac`, where the relay reads it. The job itself needs no access to the cluster.

| Case | What happens | Result |
|---|---|---|
| The job fails | The controller warns you | The last known address is kept |
| No address was ever found | The controller warns you | The machine is never put to sleep |
| Only Wi-Fi is found | The controller warns you, because waking over Wi-Fi is often unreliable | The Wi-Fi address is used |
| You set `snooze/mac` by hand | The relay uses yours | The lookup never overwrites it |

So a new machine must join the cluster and be awake once before snooze can wake it.

### What a relay does and doesn't do

- **It only acts on its own zone.** The one at site B ignores the GPU node at site A.
- **It connects out to the cluster** through a private network such as Tailscale. Nothing at the remote site is opened to the internet.
- **It has few permissions.** It can read machines and report that it's alive, and nothing else.
- **It reports every 10 seconds.** If a zone has no live relay, the controller warns you straight away instead of only waiting for the wake to fail.
- **It must run on an always-on device.** A relay on a machine that sleeps would leave nothing to wake it.

Relays only wake. Suspending stays with the controller, because it runs on the machine itself through the cluster and works from anywhere.

## Going to sleep safely

Work must never be frozen because it arrived at the last second. The controller always follows this order:

<p>
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/sleep-dark.svg">
  <img src="img/sleep-light.svg" alt="Wait for a minute without requests, block new work, ask again, then suspend. If something turned up, undo the block and stay awake." width="100%">
</picture>
</p>

> [!IMPORTANT]
> **A machine only sleeps if it can be woken again.** It needs a zone, a known MAC address and a live relay in its zone. If one is missing, it stays awake and you get a warning.

## The states

<p>
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="img/states-dark.svg">
  <img src="img/states-light.svg" alt="The three states, awake, snoozing and waking, and what moves a machine between them." width="100%">
</picture>
</p>

"Silent" means powered off, crashed or unplugged.

- **After a failed wake,** a waiting job is retried with growing pauses. For traffic, the next connection tries again.
- **Health is separate.** A pod that isn't ready gets no traffic, but its machine still counts as awake and can still sleep.
- **If you switch a machine on yourself** and nothing needs it, it goes back to sleep after about a minute. To keep it on, create a manual request first.
- **A forgotten manual request** keeps a machine awake, so the controller warns you once a day while one is active.

> [!WARNING]
> **Being logged in doesn't count,** at the machine itself or over SSH. Only a wake request keeps a machine awake. If you're going to work on one, create a manual request. Otherwise your session freezes when the machine sleeps.

## What runs where

| Part | Runs on | Its job |
|---|---|---|
| **Controller** | The always-on node, one copy | Compares wake requests with each machine's real state, asks the busy probes, and marks what should wake or sleep |
| **Activator** | The always-on node | Carries all traffic to managed services, holds it while a machine wakes, and reports activity |
| **Wake relay** | One always-on node at each site | Sends the wake signal on its own network |
| **MAC lookup job** | Each machine that can sleep | Runs once per boot and finds the network card's address |
| **Suspend job** | The machine going to sleep | Runs once and suspends it, as today |

The controller doesn't run on every machine, because a sleeping machine can't wake itself. The controller and a relay can share a node, but they are two separate programs.

### Dual-boot machines

Some machines run Linux for the cluster and Windows for their owner. A wake signal can't choose which system starts, so:

- Make Linux the default. A machine that was off then starts in Linux.
- After using Windows, restart or shut down. If it's left asleep there, it wakes there.
- While Windows is running, the machine counts as unavailable, and jobs wait.

## When something fails

| What fails | Effect | What happens |
|---|---|---|
| Controller or its node | Nothing wakes or sleeps | Awake machines stay awake. It rechecks every request when it returns |
| Activator | Managed services can't be reached, and open connections drop | Kubernetes restarts it, usually within seconds. The controller treats services as in use until it hears otherwise. Jobs aren't affected |
| The link to a remote site | Its machines can't be reached | Running work carries on, if its job is set to tolerate the outage |
| A wake relay | Sleeping machines in its zone can't be woken | The controller warns you. Awake ones stay awake, and requests wait until the relay returns |
| A job or probe is stuck | The machine stays awake | The controller warns you but never cuts work off. A job can have its own time limit |
| Full power-off | Pods start cold | It wakes only if the firmware allows Wake-on-LAN from off |

**Where warnings appear:** on the machine's node as Kubernetes events, in the request's message, and as metrics. This version doesn't send notifications anywhere else.

## Who can do what

- Only the controller, the activator and you, as the cluster's admin, can create wake requests.
- Only the relays send wake signals.
- Anyone who can deploy a workload can be given permission to write its policy.

> [!CAUTION]
> **Snooze doesn't check who is calling.** Anything that can reach a managed service, from the local network, a private network or the cluster, can use it, and so wake its machine. That's fine while everything is internal. Before opening a service to the internet, put a login or key check in front of it.

## Build order

1. **Wake requests.** The controller creates them for requests coming through Traefik, and machine state is separated from health. The API key check is removed. Apps need no change. The controller still sends the signals until step 2.
2. **First wake relay,** on the controller's own network. It takes over sending the signals. Includes the zone label and the MAC lookup.
3. **Jobs,** which also covers schedules and webhooks.
4. **Wake policies and the busy probe.**
5. **Relays at other sites.** The same program on a node in another zone.
6. **Activator.** Traffic to any service. The biggest part, and it replaces the Traefik middlewares used today. Traefik can still handle web addresses and HTTPS in front of it.

## Moving over from version 0.3

| Today | In this design |
|---|---|
| Idle time (`snooze/after`) | Becomes the policy's quiet time. Until policies exist, the current setting is used |
| Protection for running jobs | Stays until step 3 replaces it |
| The test request (`snooze/probe`) | Dropped once the pod's own readiness probe checks the real workload, not only a proxy in front of it |
| A MAC address set by hand (`snooze/mac`) | Keeps working. Remove it to let the lookup take over |
| Paths that never wake a node (`SNOOZE_NO_WAKE_PATHS`) | Keep working, and move into each policy in step 6 |
| The API key check | Dropped, with its code and settings. Apps that still send a key keep working |
| Logins, which block sleep | The suspend job stops checking for them in step 1 |
| The off switch (`snooze/enabled=false`) | Stays. The machine is then never suspended |
| The daily stay-awake window (`snooze/stay-awake`) | Dropped. A scheduled job or a manual request does the same |

## Built differently

Nothing in the design turned out to be impossible. These are the places where the code does more, or fills in a detail:

| Topic | What was built | Why |
|---|---|---|
| API group | `snooze.chefcontrol.github.io/v1alpha1` | An API group must look like a domain name. This one belongs to the project |
| Pointing a service at the activator | The controller takes the selector out of the normal service, creates the internal one, and undoes both when the policy goes away | You only write the policy, and callers keep the service's name and address |
| "In use until it hears otherwise" | The activator writes when each service was last used, then reports the time in a ConfigMap. A traffic request ends only when that report is a quiet time newer than the last use | The controller can tell "quiet" from "the activator is gone", also after a restart of either. Relays can write Leases, so a Lease could be forged by one |
| The activator's ports | The controller keeps them in a ConfigMap in its own namespace | An EndpointSlice can be changed by whoever owns its namespace |
| Suspend that does nothing | A warning, and growing pauses between the tries | Otherwise the machine would be blocked every few minutes |
| Job pod that arrives during the suspend | It wakes the machine again | Kubernetes places pods in several steps, so blocking first can't rule it out |
| Closing the gate before a sleep | The readiness gate is no longer closed. The node is marked `snooze/blocked`, and the activator checks that | The activator is the only way in, so the pods don't have to change |
| Relays | One that can't report stops sending. One on a machine that can sleep doesn't count as alive | What it last saw may be old, and nothing would wake that machine |
| Machine that runs snooze | It never sleeps, with a warning | Nothing would be left to wake it |
| Probes that run a command | The activator waits for the result to change after the wake, or for as long as a failure would take to show | Kubernetes doesn't record each result, only changes |
| Retries after a failed wake | After 2, 4, 8 minutes and so on, up to an hour. A new request is tried at once | "Growing pauses" needed numbers |
| Suspend job | It is given up after 40 seconds | One that starts late could suspend a machine that was just woken |
| Daily reminder | Also for a job or busy pod that has lasted a day | It finds stuck ones too |
| Time between busy questions | The field is `busyProbe.interval` | The design didn't name it |

## Still open

**Tried on a real machine:** a real suspend and wake, the MAC lookup, held calls (also after 11 minutes of sleep), a long streamed answer, the power button, a missing relay, and an LLM on a graphics card that was still loaded afterwards. The [measured times](../architecture.md#how-long-it-takes) are shorter than the 30 to 40 seconds assumed here.

**How do distant machines join?** They connect to the control plane over a private network such as Tailscale. The relay for other zones is built and tested with several zones in one test cluster. Two things still need testing on real machines at a second site:

- **Both directions.** The remote machine must reach the control plane's node address, and the control plane must reach the remote machine.
- **Packet size.** Tailscale carries packets of up to 1280 bytes, and a k3s network normally uses 1450. Without a smaller setting, large transfers can hang while small ones work.

Machines on the controller's own network don't depend on this.

## Appendix: all fields

A wake request belongs to the whole cluster, because machines do. A wake policy lives in the same namespace as the pods it covers.

### Wake request fields

| Field | When | Meaning |
|---|---|---|
| `spec.node` | Always | The machine to keep awake |
| `spec.because` | Exactly one reason | `job`, `service` (traffic), `pod` (busy) or `manual` (your own note, such as "maintenance") |
| `spec.until` | Optional, manual only | When a manual request ends by itself |
| `status.phase` | Set by the controller | `Waiting` (no attempt running yet), `Waking`, `Ready` or `Failed` (retrying won't help) |
| `status.message` | Set by the controller | Why, in plain words, such as "no relay in zone site-b" |
| `status.lastActive` | Set by the controller, or by the activator for traffic | When the reason was last seen to be true |

### Wake policy fields

| Field | Needed | Meaning |
|---|---|---|
| `spec.selector` | Required | Which pods it covers, by label |
| `spec.service` | For traffic | The service that goes through the activator |
| `spec.quietTime` | Optional, `20m` | How long the service must be unused before its request ends |
| `spec.ignorePaths` | Optional | Web paths that never wake the machine or count as use, such as `/health` |
| `spec.busyProbe` | Optional | `path` and `port` to ask "are you busy?", every 30 seconds unless `interval` says otherwise |
