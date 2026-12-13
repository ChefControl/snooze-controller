# snooze-controller chart

Installs [snooze-controller](https://github.com/ChefControl/snooze-controller): its Deployment (host
network, one replica), RBAC, ConfigMap, Service and the two Traefik Middlewares.

```bash
# API keys: one entry per client, created by you, never in values
kubectl -n snooze-system create secret generic snooze-api-keys --from-file=webui=./webui.key

helm install snooze-controller oci://ghcr.io/chefcontrol/charts/snooze-controller --version 0.3.1 \
  -n snooze-system \
  --set traefik.wake.node=gpu-node \
  --set auth.existingSecret=snooze-api-keys \
  --set nodeSelector."kubernetes\.io/hostname"=control-plane-node \
  --set config.SNOOZE_BROADCAST=192.0.2.255
```

Then put `snooze-system-snooze-wake@kubernetescrd` and `snooze-system-snooze-hold@kubernetescrd`, in
that order, on the Traefik entrypoint that serves the node (`helm status` prints this again).

| Value | Default | Meaning |
| --- | --- | --- |
| `traefik.wake.node` | (required) | Node that requests on the entrypoint wake |
| `auth.existingSecret` | `""` | Secret with API keys; empty: no keys checked |
| `auth.mode` | `enforce` | `enforce` or `log` |
| `image.digest` | `""` | Pin the image (`sha256:…`); wins over `image.tag` |
| `nodeSelector` | `{}` | Put it on an always-on node |
| `config` | `{}` | Any `SNOOZE_*` setting, see [configuration](../../docs/configuration.md) |

All values are documented in [`values.yaml`](values.yaml) and validated by `values.schema.json`.
