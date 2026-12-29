# 🦆🔪 Angry Duck

[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Release](https://img.shields.io/github/v/release/hatam-abolghasemi/Angry-Duck)](https://github.com/hatam-abolghasemi/Angry-Duck/releases)

**An image lifecycle manager for Kubernetes.** It gets new images onto your
nodes before the rollout asks for them, gets pods started when the registry
can't help, and keeps disks healthy, from the push to the cleanup.

Angry Duck gets a freshly pushed image onto your nodes while the rest of your
pipeline is still running, so when the rollout starts, the image is already
there. The registry serves each new layer about once and nodes share the rest
among themselves. When a node can't pull an image a neighbor already has, the
neighbor hands it over. Recent images stay on the nodes, so rolling back starts
containers instead of downloading, and images nothing uses anymore are
cleaned up before they crowd the disk.

Two small Go binaries, a controller and a worker per node, working with the
containerd and registry you already run. No database, no extra storage, no
changes to your pods.

![Image bytes delivered, all and from the registry](docs/images/registry-savings.png)

*On our staging cluster, over eight hours of deploys, Angry Duck delivered
104 GiB of images to the nodes, and only 6.7 GiB of it came from the registry.
The rest came from neighboring nodes.*

## How it started

It started with speed. Our clusters see hundreds of deploys a day, and every
rollout waited on the same thing: dozens of nodes downloading the same layers
from the registry at the same moment, only after pods had been scheduled. CI
had pushed the image minutes earlier. Why was nobody fetching it yet?

Then the other problems showed up, one by one:

- **The registry went down,** and rollouts and rollbacks stopped with it.
- **The registry was up, but the image wasn't there anymore,** while the exact
  image was sitting on the node next door. Pods stayed in `ImagePullBackOff`
  anyway.
- **Disks hit pressure because apps logged too much.** Container logs and
  images share the same disk. We can't make an app log less, but we could make
  sure images never made it worse, and free space early when it happened,
  without throwing away the image the next rollback needs.

We tried Dragonfly, then Spegel. Neither made us happy, and each covered only
part of the problem. So we built the tool we wanted, one that looks after an
image's whole life on the node. The full story is in
[How Angry Duck came to be](docs/story.md).

## The idea

**Start early, run in parallel, never block.** A push is the earliest moment
anyone knows an image will be needed, so CI tells Angry Duck right then with a
webhook and moves on. While CI updates manifests and your GitOps tool syncs,
the image is already spreading through the cluster. CI never waits for it, and
a deploy never depends on it: if Angry Duck is down or wrong, containerd pulls
from the registry exactly as it would without it.

Inside, the same rule holds. Nothing waits for a schedule when it can react to
an event: workers follow containerd's events, the controller watches stuck
pods, and every finished transfer immediately starts the next one. Each layer
spreads on its own, from any node that has it, without waiting for whole
images. The registry is only asked for what no node has yet.

**Cleanup is the other half of distribution.** Putting every new image on
every node is only safe if something keeps disks healthy. Angry Duck removes
images nothing has used for an hour, frees space early when a disk runs high,
and keeps one copy of every image the cluster stopped running, on the node with
the most room, for a day of rollbacks. Distribution pauses on a full node until
cleanup has made room.

Read [Design](docs/design.md) for the reasoning behind each choice.

## How it works

```mermaid
flowchart LR
    CI[CI pipeline] -- push --> R[(Registry)]
    CI -- webhook --> C[Controller]
    C -- "pull (few seeds)" --> S[Seed workers]
    S -- changed layers only --> R
    C -- "copy from peers" --> W[Other workers]
    S -- layers --> W
    W -- layers --> W2[More workers]
```

A **controller** (one replica) receives a webhook from CI, knows which layers
every node holds, and plans all the work. A **worker** on every node reports
its disk, images and layers, and does the pulling, sending, receiving, mirroring
and cleanup.

| Feature | What it does | 
|---|---|
| [Preheat](docs/preheat.md) | Image pre-pull on push: the few nodes that already hold most of the image pull it, so the registry serves little more than the changed layers. |
| [Propagation](docs/propagation.md) | Every other node gets each layer from whichever node already has it, the moment any node has it. The registry serves each layer about once. |
| [Rescue](docs/rescue.md) | A pod stuck in `ImagePullBackOff` gets its image copied from a node that has it, for any image. |
| [Transfers](docs/transfers.md) | Only missing layers move, as digest-verified blobs from any peer, with snapshots as a last resort. |
| [Mirror](docs/mirror.md) | A pull-only mirror on every node answers containerd from the node or a peer, even one still receiving the layer, tags included, and falls back to the registry. |
| [Companion images](docs/companions.md) | Sidecars of app pods (exporters, proxies, agents), found on their own, kept on every node so a rescheduled pod never waits for them. |
| [Image cleanup](docs/image-cleanup.md) | Removes images unused for an hour, and oldest first when the disk is above 70% (down to 40%). One node keeps a copy of every image that went unused, for 24 hours of rollbacks. Every feature has an on/off switch. |

## Quick start

You need Kubernetes 1.30+ and containerd with the overlayfs snapshotter.
Check the
[node settings](docs/node-settings.md) that decide how much Angry Duck can do,
then install.

Every release publishes both images to GitHub Container Registry
(`ghcr.io/hatam-abolghasemi/angry-duck-controller` and
`ghcr.io/hatam-abolghasemi/angry-duck-worker`) and the Helm chart next to
them, so there is nothing to clone or build:

```bash
helm upgrade --install angryduck oci://ghcr.io/hatam-abolghasemi/charts/angryduck \
  --version 1.16.1 --namespace angryduck --create-namespace \
  --set gateway.name=my-gateway --set gateway.namespace=gateway-system \
  --set gateway.hostname=angryduck.example.com
```

The webhook is exposed with a Gateway API `HTTPRoute` on a Gateway you already
run; with an ingress controller instead, set `gateway.enabled=false`,
`ingress.enabled=true` and `ingress.host`. See [Helm](docs/helm.md) for the
values, or [Installation](docs/installation.md)
for plain manifests. Then call the webhook from CI after every push:

```bash
curl -fsS -m 10 -X POST https://angryduck.example.com/webhook/preheat \
  -H "Authorization: Bearer ${ANGRYDUCK_WEBHOOK_TOKEN}" \
  -H 'Content-Type: application/json' -d "{\"image\":\"${IMAGE}\"}" || true
```

## Dashboard

The Grafana dashboard in [`grafana/`](grafana/angryduck-dashboard.json) shows
what Angry Duck does and what it saves, node by node: images it couldn't help
with, disks that are filling up, and its own cost.

![The dashboard's Overview tab](docs/images/dashboard-overview.png)

See [Observability](docs/observability.md) for every tab, the metrics and
suggested alerts.

## Documentation

New here? Read [Design](docs/design.md), then [Installation](docs/installation.md)
or [Helm](docs/helm.md), then pick a setup from [Recipes](docs/recipes.md).

| Guide | Contents |
|---|---|
| [Story](docs/story.md) | How Angry Duck came to be, one problem at a time. |
| [Design](docs/design.md) | Why it works the way it does. |
| [Architecture](docs/architecture.md) | Components, reporting, state, and an image's life from push to cleanup. |
| [Installation](docs/installation.md) | Requirements, deployment, CI integration and verification. |
| [Helm](docs/helm.md) | Installing with the chart and its values. |
| [Node settings and limits](docs/node-settings.md) | containerd and kubelet settings that help, CI and workload usage, and what Angry Duck can't do. |
| [Recipes](docs/recipes.md) | Ready-made settings for common clusters and goals. |
| [Configuration](docs/configuration.md) | Every setting, with defaults. |
| [Operations](docs/operations.md) | Status, logs, troubleshooting, upgrades and bootstrapping a node. |
| [Observability](docs/observability.md) | Metrics, the Grafana dashboard and suggested alerts. |
| [API](docs/api.md) | Controller and worker HTTP endpoints. |
| [Security](docs/security.md) | Privileges, trust boundaries and hardening. |
| [Development](docs/development.md) | Code layout, building and testing. |
| [Maintaining](docs/maintaining/README.md) | For whoever changes the code: code map, the rules every change keeps, features end to end, checklists, debugging, known limits. |
| [Comparison](docs/comparison.md) | Similar tools, feature by feature, and why one tool. |

Feature guides: [Preheat](docs/preheat.md) ·
[Propagation](docs/propagation.md) · [Rescue](docs/rescue.md) ·
[Transfers](docs/transfers.md) · [Mirror](docs/mirror.md) ·
[Image cleanup](docs/image-cleanup.md) · [Companion images](docs/companions.md) ·
[Unpacking while blobs arrive](docs/stream-unpack.md)

## Status

The current version is **1.16.1**; see the [changelog](CHANGELOG.md) and the
[releases](https://github.com/hatam-abolghasemi/Angry-Duck/releases). It runs
on the clusters it was built for, through hundreds of deploys a day. Angry
Duck targets Linux nodes running containerd 1.6 or later.

## Feedback and contributing

Running Angry Duck, or thinking about it? Tell us how it goes in
[Discussions](https://github.com/hatam-abolghasemi/Angry-Duck/discussions).
Bugs and feature requests go in
[Issues](https://github.com/hatam-abolghasemi/Angry-Duck/issues), and security
reports through the [private advisory form](https://github.com/hatam-abolghasemi/Angry-Duck/security/advisories/new).
See [Contributing](.github/CONTRIBUTING.md) to send a change,
[Development](docs/development.md) to build and test it, and
[Maintaining](docs/maintaining/README.md) for the rules a change keeps.

## License

Angry Duck is licensed under the [Apache License 2.0](LICENSE).
