# Helm

The chart in `helm/angryduck` renders exactly what `k8s/` holds: the same
objects, names, labels, settings and defaults. Only the Namespace is left to
Helm's `--create-namespace`. Whatever works with the plain manifests works with
the chart, and the other way round.

## Install

Create the Secrets first, as in
[Installation](installation.md#2-create-the-namespace-and-secrets): the chart
references `registry-pull`, `angryduck-rescue-token` and
`angryduck-webhook-token` but doesn't create them.

```bash
helm upgrade --install angryduck oci://ghcr.io/hatam-abolghasemi/charts/angryduck --version 1.16.0 \
  --namespace angryduck --create-namespace \
  -f my-values.yaml
```

Every release publishes the chart to `oci://ghcr.io/hatam-abolghasemi/charts/angryduck`, with the
same version as the images. From a clone, `./helm/angryduck` works the same.

`values.yaml` is the example setup, the same as `k8s/`. Your values file only
needs what differs. For example, images from a pull-through
cache, a private pull secret, and the webhook under a shared host's path.

```yaml
imagePullSecrets:
  - name: gitlab-docker-registry

controller:
  image:
    repository: nexus.example.com/docker-ghcr/hatam-abolghasemi/angry-duck-controller

worker:
  image:
    repository: nexus.example.com/docker-ghcr/hatam-abolghasemi/angry-duck-worker

registryCredentials:
  secretName: gitlab-registry-pull

gateway:
  name: public
  namespace: gateway-system
  hostname: api-stg.example.com
  path: /angryduck/webhook/preheat

config:
  MIRROR_REGISTRIES: ""
```

Keys you set in `config` are merged into the defaults, so the snippets in
[Recipes](recipes.md) drop straight in.

Install into `angryduck`, as the manifests do. In another namespace, set
`config.CONTROLLER_URL` to the controller's Service there.

## Values

| Value | Default | Description |
|---|---|---|
| `imagePullSecrets` | `[]` | For kubelet, when the Angry Duck images come from a private registry. |
| `controller.image.repository` | `ghcr.io/hatam-abolghasemi/angry-duck-controller` | Controller image. |
| `controller.image.tag` | the chart's `appVersion` | |
| `controller.resources` | as in `k8s/` | See [Sizing](operations.md#sizing). |
| `worker.image.repository` | `ghcr.io/hatam-abolghasemi/angry-duck-worker` | Worker image. |
| `worker.image.tag` | the chart's `appVersion` | |
| `worker.resources` | as in `k8s/` | See [Sizing](operations.md#sizing). |
| `worker.tolerations` | `[{operator: Exists}]` | Every node, tainted ones included. |
| `worker.updateStrategy` | `RollingUpdate`, `maxUnavailable: 100%` | Every worker is replaced at once on an upgrade: workers don't depend on each other, and nothing on a node waits for its worker. A broken new version takes them all down at once (nodes go on pulling from the registry); `maxUnavailable: 1` replaces them one by one. |
| `worker.streamUnpack.enabled` | `false` | Unpack layers while their blobs arrive. Adds seven capabilities, `CAP_SYS_ADMIN` among them, and mounts containerd's overlayfs snapshots writable: read [Unpacking while blobs arrive](stream-unpack.md) first. |
| `registryCredentials.secretName` | `registry-pull` | dockerconfigjson Secret for seed pulls and manifest reads. |
| `registryCredentials.optional` | `true` | Start without the Secret. Set `false` to make a missing Secret block the pods. |
| `gateway.enabled` | `true` | Expose the webhook with a Gateway API `HTTPRoute`. Needs the Gateway API CRDs and a Gateway; see [Exposing the webhook](#exposing-the-webhook). |
| `gateway.name` | `gateway` | The Gateway the route attaches to. |
| `gateway.namespace` | *(empty)* | The Gateway's namespace. Empty: the release's. |
| `gateway.sectionName` | `https` | The Gateway's listener. Empty: every listener that accepts the route. |
| `gateway.hostname` | `angryduck.example.com` | Empty: every hostname the listener accepts. |
| `gateway.path` | `/webhook/preheat` | The only path exposed, matched exactly. Another path is rewritten to `/webhook/preheat` on the way (the Gateway must support `URLRewrite`). |
| `ingress.enabled` | `false` | Expose the webhook with an Ingress. |
| `ingress.className` | `nginx` | Ingress class. |
| `ingress.annotations` | `{}` | Passed through. |
| `ingress.host` | `angryduck.example.com` | |
| `ingress.path` | `/webhook/preheat` | The only path exposed, matched exactly. |
| `serviceMonitor.enabled` | `true` | ServiceMonitors for the controller and the workers (Prometheus Operator). |
| `serviceMonitor.labels` | `{release: prometheus}` | The labels your Prometheus selects ServiceMonitors by. |
| `serviceMonitor.interval` | `15s` | Scrape interval. The dashboard assumes 15s. |
| `config` | as in `k8s/configmap-env.yaml` | Settings for both binaries, as strings. See [Configuration](configuration.md). |

Set `serviceMonitor.enabled: false` without the Prometheus Operator.

## Exposing the webhook

The chart creates an `HTTPRoute` by default. It doesn't create the Gateway: point
`gateway.name`, `gateway.namespace` and `gateway.sectionName` at yours. A
Gateway in another namespace has to allow routes from Angry Duck's
(`allowedRoutes.namespaces` on the listener). Check that it took the route:

```bash
kubectl -n angryduck get httproute angryduck-webhook -o jsonpath='{.status.parents[*].conditions}'
```

`Accepted` and `ResolvedRefs` should be `True`. On a cluster without the
Gateway API CRDs, Helm refuses the install or upgrade (`no matches for kind
"HTTPRoute"`) and changes nothing.

With an ingress controller instead:

```yaml
gateway:
  enabled: false

ingress:
  enabled: true
  className: nginx
  host: angryduck.example.com
```

Both can be on at once, to move from one to the other. If CI runs inside the
cluster, turn both off and [call the Service](recipes.md#ci-runners-inside-the-cluster).

## Upgrading

```bash
helm upgrade angryduck oci://ghcr.io/hatam-abolghasemi/charts/angryduck --version <new version> -n angryduck -f my-values.yaml
```

Read the [changelog](../CHANGELOG.md) first. Optionally, have the new worker
image on every node before the upgrade, delivered by the Angry Duck you are
replacing: preheat it through the webhook (see
[Upgrading](operations.md#upgrading)), then upgrade once it has spread. Every
worker then restarts at once without waiting on a pull.

Like `kubectl apply`, a change to
`config` alone doesn't restart anything: run
`kubectl -n angryduck rollout restart deploy/angryduck-controller ds/angryduck-worker`.
The controller and workers are independent: the controller rebuilds its state
from worker reports within seconds, and workers keep serving peers during a
controller restart. If a node can't reach the registry,
[bootstrap the new worker image there by hand](operations.md#bootstrapping-a-node-by-hand)
before upgrading.

## Uninstalling

```bash
helm uninstall angryduck -n angryduck
```

Each worker sees its DaemonSet deleted and cleans up its node; see
[Operations](operations.md#uninstalling). The ClusterRole and
ClusterRoleBinding go with the release; the Secrets you created stay.
