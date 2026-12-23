# Operations

Commands assume the release is in `snooze-system`, and `NODE` is the node that sleeps.

## See what it is doing

```bash
kubectl get nodes -L snooze/enabled,snooze/state                 # state per node
kubectl get events -A --field-selector involvedObject.kind=Node  # Snoozing, Waking, Awake, SnoozeWakeFailed, SnoozeRepaired, SnoozeStateMismatch
kubectl -n snooze-system logs deploy/snooze-controller           # every transition, with the reason
```

The controller answers only local callers, so read its metrics through a port-forward:

```bash
kubectl -n snooze-system port-forward deploy/snooze-controller 8090 &
curl -s localhost:8090/metrics
```

| Metric | Meaning |
| --- | --- |
| `snooze_state{node,state}` | 1 for the node's current state |
| `snooze_snoozes_total`, `snooze_wakes_total` | Completed snoozes and wakes |
| `snooze_wake_failures_total` | Wakes that hit the deadline (also event `SnoozeWakeFailed`) |
| `snooze_recoveries_total` | Nodes found awake while marked snoozing |
| `snooze_repairs_total` | Nodes labelled `awake` while a snooze was still in place, then repaired (also event `SnoozeRepaired`) |
| `snooze_auth_requests_total{key,result}` | Requests by API-key name, `accepted`, `missing` or `unknown` |

## Everyday switches

```bash
kubectl label node NODE snooze/enabled=false --overwrite              # keep it awake
kubectl label node NODE snooze/enabled=true --overwrite               # let it snooze again
kubectl annotate node NODE snooze/after=45m --overwrite               # idle time for this node
kubectl annotate node NODE snooze/stay-awake=08:00-12:00 --overwrite  # daily window, in SNOOZE_TZ
kubectl annotate node NODE snooze/stay-awake-                         # remove the window
```

## API keys

```bash
# add a client (or rotate one: remove it, then add it again)
openssl rand -hex 32 | tr -d '\n' > cli.key
kubectl -n snooze-system get secret snooze-api-keys -o json \
  | jq --arg v "$(base64 < cli.key)" '.data["cli"]=$v' | kubectl apply -f -

# revoke a client: takes effect within 10 s, no restart
kubectl -n snooze-system patch secret snooze-api-keys --type=json -p '[{"op":"remove","path":"/data/cli"}]'

# who was refused
kubectl -n snooze-system logs deploy/snooze-controller | grep refused
```

Some clients store the key in their own settings once they have it. Open WebUI, for example, keeps
it in its database, which then overrides its environment, so update it there as well.

## Troubleshooting

| Symptom | Likely cause | Check |
| --- | --- | --- |
| Never goes to sleep | A connection stays open on the entrypoint, a `snooze/stay-awake` window applies, another Job runs on the node, or Traefik's metrics can't be read | The controller logs; `traefik_open_connections` in Traefik's metrics |
| Clients get 401 | Missing or wrong key, or a client still sends an old one it saved | `grep refused` in the logs shows the path and user agent; the metrics show which key names are accepted |
| Clients get 503 at once | A no-wake path (`/v1/models`, `/health`) while the node sleeps: expected | Send a real request to wake it |
| Event `SnoozeStateMismatch`, "not answering for …" | The node was powered off, crashed or lost its network while awake | Nothing to fix in the controller: the next request sends wake packets. Waking from a full power-off needs Wake-on-LAN from S5 enabled in firmware |
| Event `SnoozeRepaired`, or `SnoozeStateMismatch` with "never undone" | Something set `snooze/state=awake` while the node was snoozing, typically node labels re-applied by the node's agent at boot (k3s `node-label`, kubelet `--node-labels`) | Remove the `snooze/*` labels from the agent's configuration and set them with `kubectl label` |
| Wake fails (`SnoozeWakeFailed`) | Wrong `snooze/mac`, a broadcast address that doesn't reach the node's LAN, or Wake-on-LAN disabled in firmware or on the NIC | `snooze/mac` on the node, `SNOOZE_BROADCAST`, the NIC's Wake-on-LAN setting (`ethtool <nic>` shows `Wake-on: g`) |
| Wakes, but requests time out | The workload takes longer than `snooze-hold` waits (150 s), or its probe fails | Raise `traefik.hold.timeout`; check the probe URL in `snooze/probe` |
| Pods were evicted while it slept | The workload lacks the `NoExecute` tolerations | [What a workload needs](architecture.md#what-a-workload-needs) |
| Node stays in `waking` | It falls back to `snoozing` after `SNOOZE_DEADLINE` (3m), and the next request tries again | The logs show what it waits for (`answering`, `probe`) |
