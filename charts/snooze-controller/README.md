# snooze-controller chart

Installs [snooze-controller](https://github.com/ChefControl/snooze-controller): the controller and the
activator (one copy each), a wake relay on every node labelled `snooze/relay=true`, the two CRDs, and the
permissions for each program.

```bash
helm install snooze-controller oci://ghcr.io/chefcontrol/charts/snooze-controller \
  -n snooze-system --create-namespace \
  --set nodeSelector."kubernetes\.io/hostname"=always-on-node
```

`helm status` prints what to do next. Coming from 0.3, follow the
[upgrade guide](../../docs/operations.md#upgrading-from-03): the values `traefik` and `auth` are gone.

| Value | Default | Meaning |
| --- | --- | --- |
| `nodeSelector` | `{}` | Put the controller and the activator on an always-on node |
| `image.digest` | `""` | Pin the image of the controller, activator and relay (`sha256:…`); wins over `image.tag` |
| `nodeImage.digest` | `""` | Pin the image for the jobs on the machines that sleep; wins over `nodeImage.tag`, which defaults to `image.tag` |
| `config` | `{}` | Any `SNOOZE_*` setting, see [configuration](../../docs/configuration.md#settings) |
| `policyEditor.create` | `true` | The ClusterRole `snooze-policy-editor`, to bind to people who write policies |
| `policyEditor.aggregate` | `false` | Add it to Kubernetes' `admin` and `edit` roles |

All values are documented in [`values.yaml`](values.yaml) and validated by `values.schema.json`.

Uninstalling leaves the CRDs, and so your policies and wake requests, in place. Delete the policies
first, or their services keep pointing at the activator:
[removing snooze](../../docs/operations.md#removing-snooze).
