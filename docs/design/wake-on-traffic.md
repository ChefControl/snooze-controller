# Design: wake on traffic (0.4)

Status: **proposal**. Nothing here is built yet.

Today a sleeping node wakes only when an HTTP request comes through one Traefik entrypoint whose
ForwardAuth asks the controller. Every workload that should wake the node has to be reached
through that route. This design removes that coupling: **any TCP connection to a Service whose
pods are on a sleeping node wakes the node**, whoever sends it, wherever it runs, and whatever
protocol it speaks (HTTP, WebSocket, gRPC, a database, plain TCP). Workloads call ordinary
Services and know nothing about snooze.

- [The idea](#the-idea)
- [Standing in for a sleeping pod](#standing-in-for-a-sleeping-pod)
- [The activator](#the-activator)
- [Deciding that a node is idle](#deciding-that-a-node-is-idle)
- [Which Services take part](#which-services-take-part)
- [What a workload still needs](#what-a-workload-still-needs)
- [What leaves the controller: API keys](#what-leaves-the-controller-api-keys)
- [Moving the existing HTTP path](#moving-the-existing-http-path)
- [Chart changes](#chart-changes)
- [Tests](#tests)
- [Limits](#limits)
- [Open questions](#open-questions)
- [Checked so far](#checked-so-far)

## The idea

While a node sleeps, a small TCP proxy on the always-on node, the **activator**, stands in for
its pods. The controller makes each affected Service point at the activator by adding one extra
EndpointSlice. The first connection wakes the node. The activator holds that connection until a
real pod is ready, then joins the two ends. Once the node is awake the extra slice goes away, and
traffic flows straight to the pods again, without passing through the always-on node.

```mermaid
flowchart TB
  client(["Any client:<br/>pod, Traefik, NodePort"])
  svc["Service"]
  subgraph on["Always-on node"]
    act["activator"]
    ctrl["snooze-controller"]
  end
  subgraph off["Sleeping node"]
    pod["Workload pod"]
  end
  client --> svc
  svc -->|"asleep: extra slice"| act
  svc -->|"awake: pod's own slice"| pod
  act -->|"1. wake node"| ctrl
  ctrl -.->|"2. Wake-on-LAN"| off
  act -->|"3. join, once ready"| pod
```

The controller keeps the decisions it makes today: when to suspend, how to wake, the state
machine and its timeouts. What changes is the trigger for waking and the signal for idleness.

## Standing in for a sleeping pod

A Service with a selector gets its EndpointSlices from the control plane's EndpointSlice
controller, labelled `endpointslice.kubernetes.io/managed-by: endpointslice-controller.k8s.io`.
Any other component may add more slices for the same Service under its own `managed-by` value.
Service proxies read every slice that carries `kubernetes.io/service-name: <service>`. Checked on
this cluster (see [Checked so far](#checked-so-far)), kube-proxy and Traefik both merge such a
slice, and the EndpointSlice controller leaves it alone.

So, for each Service that takes part, the controller writes one slice:

```yaml
apiVersion: discovery.k8s.io/v1
kind: EndpointSlice
metadata:
  name: <service>-snooze
  namespace: <service namespace>
  labels:
    kubernetes.io/service-name: <service>
    endpointslice.kubernetes.io/managed-by: snooze-controller
  ownerReferences: [<the Service>]        # deleted with the Service
addressType: IPv4
ports:
  - name: <service port name>             # matched to the Service port by name
    protocol: TCP
    port: <activator listener port>       # one per Service port, see below
endpoints:
  - addresses: [<activator pod IP>]
    conditions: {ready: true}             # copied from the activator pod's readiness
```

**One listener port per Service port.** A slice may name any port number, and the proxies use
it. The activator gets its own port for every Service port, from a range inside its pod (for
example 20000 to 29999), so it knows which Service a connection was meant for. The alternatives
fail:
- Listening on the Service's `targetPort` collides as soon as two Services use the same one.
- Reading the original destination (`SO_ORIGINAL_DST`) doesn't work in a pod: the address
  translation happens in the node's network namespace, and the connection-tracking entry the call
  needs is not visible from the activator's.

The controller picks the port and records it in the slice, so the slices are the whole mapping.
A restarted controller or activator reads it back from them.

**Order matters, so nothing is ever left without an endpoint:**

| Moment | Steps, in order |
| --- | --- |
| Going to sleep | Write the activator slices → close the readiness gates (the pods leave their own slices) → cordon, condition, suspend Job, as today |
| Waking | Open the gates → wait one tick so kube-proxy has the pods' endpoints → delete the activator slices |
| Activator restarts | The controller rewrites the slices with the new pod IP, and copies its readiness into them |

During the overlap after a wake, both the pods and the activator are in rotation. That's
harmless: the activator joins to a ready pod at once.

## The activator

A new Deployment on the always-on node, from the same image (`snooze-controller activator`), in
the pod network.
- **Not on the host network:** its listeners would then be open to the whole LAN, exposing
  ClusterIP-only Services.
- **Not inside the controller:** the controller has to stay on the host network to send its
  broadcast wake packets.

For each connection:
1. Accept it. A client's connect succeeds at once, so its connect timeout doesn't matter; its
   read timeout does (see [Limits](#limits)).
2. Look up the Service and port that listener stands for. Find the backing node from the
   Service's own slices: each endpoint carries `nodeName`.
3. Ask the controller to wake that node, with `POST /wake?node=<name>` on the existing port. It
   is already open to the pod network and nothing else. Repeated asks are cheap: the
   controller's existing resend throttle applies.
4. Watch the Service's own slices until an endpoint is ready, then open a connection to it and
   copy bytes both ways. Nothing is parsed, so any TCP protocol works.
5. If the wake deadline passes first (`SNOOZE_DEADLINE`, 3 m today), close the connection.

**Connections joined during a wake stay on the always-on node until they close.** A pooled HTTP
keep-alive connection can live for hours, which would keep a Wi-Fi link in the data path. So once
the activator slices are gone, the activator closes a joined connection after it has carried no
bytes in either direction for `SNOOZE_DRAIN_IDLE` (proposed: 60 s). Clients reconnect, and their
new connections go straight to the pod. Connections carrying data are never cut.

**Optional: HTTP-aware ports.** A Service port with `appProtocol: http` lets the activator read
the request line before it wakes anything. Paths in `SNOOZE_NO_WAKE_PATHS` (`/v1/models`,
health checks) then get an immediate 503 instead of a wake, as today. Every other port is plain
TCP.

The activator holds a handful of goroutines and no state. One replica is enough. It needs read
access to Services, EndpointSlices and its own Pod.

## Deciding that a node is idle

Today the idle clock is reset by requests through the entrypoint and by Traefik's open-connection
count. Neither sees traffic that doesn't pass through Traefik. The replacement counts the bytes
the node's pods actually send and receive:

- **Source:** the kubelet's Summary API (`/stats/summary`), called directly on the kubelet port
  with the controller's own token. It returns `rxBytes` and `txBytes` per pod, for the pod's
  network interface (loopback inside the pod isn't counted). On this cluster's kubelet, that call
  needs only the RBAC permission **`get nodes/stats`**, and refused every other kubelet path. The
  kubelet's certificate checks against the cluster CA that every pod already has.
  - The proposal's first idea was the cAdvisor metrics through the API server's node proxy. That
    needs `nodes/proxy`, which [Kubernetes warns](https://kubernetes.io/docs/concepts/security/rbac-good-practices/)
    is not read-only: it allows running commands in every pod on the node.
- **What counts:** only pods that carry the `snooze/awake` gate. DaemonSets, the network plugin
  and monitoring agents have their own traffic and don't keep the node awake.
- **Noise:** a pod is active in a minute when its bytes, in plus out, exceed
  `SNOOZE_ACTIVE_BYTES` per minute. Health probes, TCP keepalives and an idle WebSocket stay below
  it.
  - Measured over two minutes on pods idling on this cluster:
    - A web UI with its probes and timers: about 9 KB per minute.
    - A load-balancer pod: 70 bytes per minute.
    - Traefik, which watches the API server, reached 81 KB per minute. It carries no gate, so it
      wouldn't count.
  - The LLM pod's TCP probe every 5 s comes to an estimated 5 KB per minute. That's to be
    measured while the node is awake, before the default is fixed.
  - One real LLM exchange carries the conversation so far and a streamed answer, typically tens
    of KB.
  - Proposed default: 32 KiB per minute. Settable per node with the annotation
    `snooze/active-bytes`.
- **Also active:** a connection the activator is holding or has joined, a running Job on the node
  (as today), and a stay-awake window (as today).
- **Traefik's open-connection count** is no longer needed: a streaming response moves bytes every
  second. It stays available, off by default, for one release, then goes.

The summary refreshes about every 10 to 15 s. That is plenty, given that the idle timeout is
minutes long. One known gap: a single request that stays silent longer than the idle timeout (20
minutes by default) would be missed. Nothing in this cluster does that.

## Which Services take part

**Recommended: automatic, keyed on the readiness gate.** A Service takes part when any of its
endpoints is a pod with the `snooze/awake` gate on a node labelled `snooze/enabled: "true"`. The
pod already declares that it lives with a sleeping node, so the Service needs no label. Opt out
with the Service annotation `snooze/wake-on-traffic: "false"`.

The alternative, opting in with a Service label, puts snooze knowledge on every Service. Two
Service types are skipped:
- **Headless Services** (`clusterIP: None`): clients connect to the endpoint address on a port
  they already know, so the activator's own port numbers can't work.
- **UDP and SCTP ports:** the activator speaks TCP only. Those ports stay without endpoints while
  the node sleeps, as today.

## What a workload still needs

The two settings from [Architecture](../architecture.md#what-a-workload-needs) stay:
- **The readiness gate**, which takes the pod out of its Service while the node sleeps.
- **The NoExecute tolerations,** which stop the pod from being evicted from the sleeping node.

Kubernetes allows neither to be added to a pod after it is created (tolerations can only be added
to, and readiness gates are fixed), so they must be there at creation.

To keep them out of workload manifests, the chart can ship a **MutatingAdmissionPolicy** (stable
and on by default since Kubernetes 1.36, so no webhook server or certificates). It adds both
settings to every pod created in a namespace labelled `snooze/workloads: "true"` whose node
selector or affinity targets a snooze node. It's optional, and off by default.

## What leaves the controller: API keys

API keys decide who may use the LLM gateway, not when a node wakes, so they move out of the
controller. Where they go changes one thing: **whether a request without a key can wake the
node.**

| Option | Keyless request while asleep | Cost |
| --- | --- | --- |
| **A. At the edge, before the Service** (a small ForwardAuth service on the always-on node) | 401, the node stays asleep | One small extra Deployment: today's key code, moved to its own binary with no wake logic |
| **B. In the LLM's own proxy** (on the sleeping node) | Wakes the node, then 401 | Nothing extra, but any stray request wakes the machine |

**Recommended: A.** It keeps today's tested behaviour, where keyless, wrong-key and scanner
traffic never wakes the machine. Traefik has no built-in API-key middleware, so this means a tiny
service. It would live in this repo as `cmd/keygate` with its own chart toggle, and has nothing to
do with waking.

Callers inside the cluster that use the Service directly skip that edge check, as they do today.
A NetworkPolicy can close that gap if wanted.

## Moving the existing HTTP path

The LLM can move to the generic path without clients changing their URLs:

1. **Ship 0.4 alongside the current path.** `/auth` keeps working and Traefik's middlewares
   stay. The activator slices appear only while the node sleeps, so while it's awake nothing
   changes.
2. **Make Traefik's entrypoint ordinary.** Drop `snooze-wake` and `snooze-hold` from the
   entrypoint, put the key check (option A) on it, and keep the port. Traefik reads the activator
   slice like any other, so a request to a sleeping node waits in the activator. Raise the
   entrypoint and client read timeouts above the wake time; today's 180 s idle timeout already
   covers it.
3. **Retire `/auth`.** Keep it one release with a deprecation log line, then remove it.

Rollback at every step is a values change in the chart.

## Chart changes

- `activator.enabled` (default `true`), `activator.portRange`, `activator.resources`,
  `activator.nodeSelector`.
- RBAC:
  - Controller: `endpointslices` create, update and delete; `services` get, list and watch; `get
    nodes/stats`.
  - Activator: `services` and `endpointslices` get, list and watch.
- `traefik.enabled` stays and defaults to `false` from 0.5.
- `admissionPolicy.enabled` (default `false`) for the optional MutatingAdmissionPolicy.
- `keygate.enabled` (default `false`) if option A is chosen.
- `config` gains `SNOOZE_ACTIVE_BYTES` and `SNOOZE_DRAIN_IDLE`.
- Docs: update the architecture page and its diagrams, the configuration table and the
  operations guide.

## Tests

**Unit tests**, with the fake clientset:
- **Slice logic:** which Services take part; port allocation, stable across restarts; slice
  contents; the write and delete order around snooze and wake; the activator moving to a new IP.
- **Idle logic:** bytes per minute from two summaries, the threshold, counter resets after a pod
  restart, and gated pods only.
- **State machine:** the existing table, with the activity input renamed.
- **Activator:** a fake backend proves that bytes flow both ways after the join, that the deadline
  closes held connections, and that idle joined connections are drained while busy ones are not.

**Live tests**, on the cluster:
1. With the node asleep, a client pod on the always-on node opens a plain TCP connection to a
   ClusterIP Service backed by a pod on the sleeping node. The node wakes, and the connection
   carries data once the pod is ready.
2. The same, over a WebSocket held open and silent. The node still suspends after the idle time.
3. The LLM through Traefik's entrypoint: a chat request to the sleeping node wakes it and gets an
   answer. Open WebUI keeps working.
4. A keyless request to the entrypoint gets 401 and the node stays asleep (wakes counter
   unchanged).
5. Once the node is awake, the activator slices are gone, and new connections don't pass through
   the always-on node (the activator's join counter stays flat).
6. Delete the activator pod while the node sleeps. The slices follow the new pod, and the next
   connection still wakes the node.

## Limits

- **Pod IPs used directly** (not through a Service) can't be intercepted. A pod-to-pod call by
  IP to a sleeping node times out, as today.
- **Client read timeouts** must outlast a wake, about 30 to 40 s here. A client that gives up
  sooner retries into a node that is already waking.
- **The pod sees the activator as the source** for connections joined during a wake. Afterwards
  it sees the real caller.
- **Traffic policy `Local`** works on this layout because, while the node sleeps, every caller
  is on the always-on node. A cluster with several always-on nodes would need the activator on
  each (a DaemonSet). That's not planned.
- **Any TCP connection wakes the node,** from inside the cluster or through anything exposed to
  the LAN. That is the point of the design, but it makes the edge key check (option A) and the
  no-wake paths the only filters left.

## Open questions

1. **API keys:** keep them at the edge in a small `keygate` (A, recommended), or move them into
   the LLM proxy and accept that keyless requests wake the node (B)?
2. **Opting in:** automatic, keyed on the readiness gate (recommended), or a label on each
   Service?
3. **Injecting the gate and tolerations** with a MutatingAdmissionPolicy: worth adding in 0.4, or
   keep the two settings in workload manifests for now?
4. **No-wake paths:** keep HTTP-aware ports so `/v1/models` doesn't wake the node, or accept
   that opening Open WebUI wakes it?
5. **Draining joined connections** after 60 s without traffic: acceptable, or should joined
   connections be left alone?

## Checked so far

Each check below ran on this cluster (k3s v1.37, kube-proxy in iptables mode, Traefik 3.7) in a
throwaway namespace, which was deleted afterwards. The setup:
- **Backend pod:** carries a custom readiness gate.
- **"Activator" pod:** answers on port 18080.
- **Service:** port 80, `targetPort` 8080, selecting only the backend.
- **Extra slice:** points at the activator pod on 18080.

| Situation | Through the ClusterIP (kube-proxy) | Through a Traefik IngressRoute |
| --- | --- | --- |
| Backend gated off, no extra slice | 8 of 8 time out | not run |
| Backend gated off, extra slice | 8 of 8 reach the activator | 8 of 8 reach the activator |
| Backend ready, extra slice | 7 backend, 1 activator | 4 backend, 4 activator |
| Backend ready, extra slice deleted | not run | 8 of 8 reach the backend |

The EndpointSlice controller left the extra slice in place throughout.

The kubelet's Summary API was checked too. A service account allowed only `get nodes/stats`
received `/stats/summary` (per-pod `rxBytes` and `txBytes`), and was refused `/metrics/cadvisor`,
`/pods`, `/runningpods` and `/configz`.
