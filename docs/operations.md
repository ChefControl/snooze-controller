# Operations

Commands assume the release is in `snooze-system`. `NODE` is a machine that sleeps.

- [See what it is doing](#see-what-it-is-doing)
- [Everyday commands](#everyday-commands)
- [Add a machine, a site or a service](#add-a-machine-a-site-or-a-service)
- [Try a machine](#try-a-machine)
- [Upgrading from 0.3](#upgrading-from-03)
- [Removing snooze](#removing-snooze)
- [Troubleshooting](#troubleshooting)

## See what it is doing

```bash
kubectl get wakerequests                                         # why each machine is awake
kubectl get nodes -L snooze/state,snooze/enabled,topology.kubernetes.io/zone
kubectl get events -A --field-selector involvedObject.kind=Node  # sleeps, wakes and warnings
kubectl get events -A --field-selector reason=PolicyProblem      # policies that need your attention
kubectl -n snooze-system logs deploy/snooze-controller           # every decision, with its reason
kubectl -n snooze-system logs deploy/snooze-activator            # what held connections wait for
```

[Metrics](configuration.md#metrics) are on port 8090 of the controller and 8091 of the activator.

## Everyday commands

Keep a machine awake, for example before you log in to work on it:

```bash
kubectl create -f - <<EOF
apiVersion: snooze.chefcontrol.github.io/v1alpha1
kind: WakeRequest
metadata: {name: maintenance}
spec: {node: NODE, because: {manual: replacing a fan}}
EOF
```

Let it sleep again:

```bash
kubectl delete wakerequest maintenance
```

Never suspend it, whatever happens (`true` turns it back on):

```bash
kubectl label node NODE snooze/enabled=false --overwrite
```

To keep a machine awake every morning, or to wake it on a schedule, run a CronJob that names it in its
node selector.

## Add a machine, a site or a service

- **Machine:** turn on Wake-on-LAN in its firmware and on its network card. Label it with its zone and
  `snooze/enabled=true` while it is awake. Its MAC address is looked up within a minute.
- **Dual-boot machine:** make Linux the default. A wake signal can't choose which system starts. After
  using the other system, restart or shut down.
- **Site:** give its nodes their own zone, and label one always-on node there `snooze/relay=true`. If that
  node has a taint, add it to `relay.tolerations` in the chart's values.
  Joining machines over a private network such as Tailscale has not been tested yet. Check that both sides
  reach each other's node address, and that the cluster network's packet size fits (Tailscale carries at
  most 1280 bytes).
- **Service:** see [what a workload needs](architecture.md#what-a-workload-needs), then write a
  [policy](configuration.md#wake-policy).

## Try a machine

Do this once for each new machine, before you rely on it. Stay next to it: if a wake fails, only its power
button brings it back.

**1. Hold it awake, and allow it to sleep.** It should stay on for as long as the request exists.

```bash
kubectl create -f - <<EOF
apiVersion: snooze.chefcontrol.github.io/v1alpha1
kind: WakeRequest
metadata: {name: try}
spec: {node: NODE, because: {manual: trying sleep and wake}}
EOF
kubectl label node NODE snooze/enabled=true --overwrite
```

**2. Let it sleep.** About a minute after this it should be off, and not answer a ping:

```bash
kubectl delete wakerequest try
```

If it stays on, `kubectl get wakerequests` and the node's events say why.

**3. Wake it.** Create the request from step 1 again. The machine should come back by itself, and the
request's phase should become `Ready`. Then delete the request.

**4. Call a service on it while it sleeps,** if it has a policy. The call should be answered, and the pod
should show no restart. Try it once more after 10 minutes of sleep: that is long enough for Kubernetes to
evict a pod without the [tolerations](architecture.md#what-a-workload-needs). If the pod uses a graphics card,
make sure the call really uses it.

## Upgrading from 0.3

Snooze no longer needs Traefik, API keys or a readiness gate. Traffic goes through the activator, and each
workload gets a policy. Managed services are briefly unreachable during steps 3 and 5, so pick a quiet moment.

Version 0.3 let a machine sleep after 20 quiet minutes. Now it sleeps about a minute after its last wake
request ends, and only traffic to a service with a policy, a busy probe, a job or you can cause one.
**Anything else that runs there no longer keeps the machine awake.** Go through it before step 6.

Save your values first, and note `snooze/mac` of each machine: you need both to go back.

> [!WARNING]
> **API keys are no longer checked.** If anything outside your own network can reach the Traefik
> entrypoint, put another login or key check in front of it before step 3.

**1. Keep the machine awake.** If it is asleep, send it a request first.

```bash
kubectl label node NODE snooze/enabled=false --overwrite
kubectl get node NODE -L snooze/state   # must say awake
```

**2. Label the nodes.** Do this for each machine and for the always-on node in its network.

```bash
kubectl label node NODE ALWAYS_ON_NODE topology.kubernetes.io/zone=site-a
kubectl label node ALWAYS_ON_NODE snooze/relay=true
```

If other software in the cluster already uses the zone label, check first what a new value would change.

**3. Take the two middlewares off the Traefik entrypoint,** `snooze-system-snooze-wake@kubernetescrd` and
`snooze-system-snooze-hold@kubernetescrd`. The upgrade deletes them, and as long as the entrypoint names a
missing middleware, every route on it answers `404`. The entrypoint and its routes can stay as they are.

**4. Clean up your values and upgrade.** Remove `traefik` and `auth`; the chart refuses them. Under
`config`, remove what the table below replaces. Remove `image.digest` and `image.tag`, or set them to the
new version: the old image has no activator and no relay. If you pull images through a registry of your own, it
also needs `snooze-node`, the image for the jobs on the machine: set `nodeImage.repository`. Don't use `--reuse-values`.

```bash
helm upgrade snooze-controller oci://ghcr.io/chefcontrol/charts/snooze-controller \
  -n snooze-system -f values.yaml
```

If k3s installed snooze from a `HelmChart` object, change that object instead of running `helm`. Set
`spec.version` and `spec.valuesContent` **in one change**, because the new chart refuses the old values. Set
`spec.failurePolicy: abort` in the same change: by default, k3s uninstalls and reinstalls a chart when its upgrade
fails. A Traefik that came with k3s has its entrypoints in the `HelmChartConfig` named `traefik`.

Before you go on, all three programs must be ready:

```bash
kubectl -n snooze-system get deployments,daemonsets
```

| Version 0.3 | Now |
| --- | --- |
| `snooze/after`, `SNOOZE_DEFAULT_AFTER` | `quietTime` in each policy. The machine sleeps about a minute after it |
| `SNOOZE_NO_WAKE_PATHS` | `ignorePaths` in each policy |
| `snooze/stay-awake`, `SNOOZE_TZ` | A CronJob on the machine, or a manual wake request |
| `snooze/probe`, `SNOOZE_PROBE_BODY`, `SNOOZE_PROBE_TIMEOUT` | The pod's own readiness probe. Make sure it checks the real work |
| `snooze/mac` | Still used. Remove it to use the address that was looked up |
| `SNOOZE_BROADCAST`, `SNOOZE_RESEND` | Still used, by the relay. By default it now signals every network of its node |
| `SNOOZE_TRAEFIK_METRICS`, `SNOOZE_ENTRYPOINT`, `SNOOZE_ALLOW_CIDRS` | Gone |
| `auth.*`, `SNOOZE_KEYS_DIR`, `SNOOZE_AUTH_MODE` | Gone. Apps that still send a key keep working |
| `traefik.*` | Gone |
| `SNOOZE_JOB_IMAGE` | Gone. The suspend job runs from `nodeImage` |

**5. Write a policy for each service** that should wake the machine. For an LLM, for example:

```yaml
apiVersion: snooze.chefcontrol.github.io/v1alpha1
kind: WakePolicy
metadata: {name: llm, namespace: llm}
spec:
  selector: {app: llm}
  service: llm
  quietTime: 20m
  ignorePaths: [/health, /healthz, /v1/models]
```

**6. Check, then let it sleep.** The service should have no selector any more, and a request should work. Then
[try the machine](#try-a-machine).

```bash
kubectl -n llm get service llm -o wide
kubectl get events -A --field-selector reason=PolicyProblem
kubectl get node NODE -o jsonpath='{.metadata.annotations}'   # has snooze/found-mac or snooze/mac
kubectl label node NODE snooze/enabled=true --overwrite
```

**7. Tidy up when it suits you.** Remove the readiness gate `snooze/awake` and the annotation `snooze/probe`
from the workload. That restarts its pods; until then snooze keeps the gate open. Remove the node
annotations `snooze/after` and `snooze/stay-awake`, and delete the Secret with the API keys.

**Going back to 0.3:**

1. Wake the machine and set `snooze/enabled=false`.
2. Delete the policies, and wait until `kubectl get services -A -l snooze/managed` finds nothing.
3. Run `helm rollback`, or put the old version and values back in the `HelmChart` object, again in one change.
4. Put the middlewares back on the entrypoint once they exist again.
5. Set `snooze/mac` if you removed it: 0.3 doesn't look it up.

## Removing snooze

In this order, because only a running controller gives the services back and wakes a machine:

1. Set `snooze/enabled=false` on every machine, and wake the ones that sleep with a manual wake request.
2. Delete the policies, and wait until `kubectl get services -A -l snooze/managed` finds nothing.
3. `helm uninstall snooze-controller -n snooze-system`
4. The two CRDs stay, and so do the ConfigMaps `snooze-ports` and `snooze-activator`. Delete the CRDs to
   remove all wake requests and policies for good.

## Troubleshooting

| Symptom | Likely cause | What to do |
| --- | --- | --- |
| Never goes to sleep | Something needs it | `kubectl get wakerequests` says what |
| No wake request, but still awake; event `CannotWake` | It couldn't be woken again: no zone, no valid MAC address or no live relay | The event says which |
| Event `SuspendFailed` | It was told to suspend but kept running: its firmware or a driver refuses | `systemctl suspend` on the machine, then `journalctl -b -u systemd-suspend` |
| Event `RunsSnooze` | The controller or the activator runs on this machine, so it never sleeps | Set `nodeSelector` in the chart's values to an always-on node |
| Event `ActivatorSilent` | The activator isn't running or can't reach the API server | Look at its pod and its logs |
| Event `BusyProbeFailed` | The app doesn't answer `200` or `204` | Fix the app, or the path and port in the policy |
| Event `StillAwake` | A manual request, job or busy pod has kept it awake for a day | Delete the request if it was forgotten. Give the job a time limit |
| Event `SnoozeWakeFailed` | Wrong MAC address, Wake-on-LAN is off, or the machine has no power | `ethtool <card>` should show `Wake-on: g`. Waking from a full power-off must be turned on in the firmware |
| Event `OnlyWiFi` | It has no cable, and waking over Wi-Fi is often unreliable | Connect a cable |
| Event `MACLookupFailed` | No network card leads to a router, or the job couldn't run | Set `snooze/mac` yourself, or remove the annotation `snooze/boot-id` to try again |
| Event `PolicyProblem` | The service doesn't exist, is headless, has a port that isn't TCP or endpoints made by hand, or another policy has it | The event says which |
| Requests get `503` after 3 minutes | The machine or its pod didn't come back in time | The activator's log says what it waited for |
| Requests get `503 asleep` | The path is in `ignorePaths`: expected | Send a real request to wake it |
| The service's selector comes and goes | Another tool keeps applying it | Leave `spec.selector` out of the manifest: [how the routing works](architecture.md#traffic-the-activator) |
| Every route on a Traefik entrypoint answers `404` after the upgrade | The entrypoint still names the middlewares of 0.3 | [Step 3 of the upgrade](#upgrading-from-03) |
| Pods were evicted while it slept | The tolerations are missing | [What a workload needs](architecture.md#what-a-workload-needs) |
| Event `SnoozeRepaired`, or `SnoozeStateMismatch` with "never undone" | Something changed `snooze/state`, usually labels in the node agent's configuration | Remove the `snooze/*` labels there and set them with `kubectl label` |
