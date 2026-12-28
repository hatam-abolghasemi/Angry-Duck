# Security

Angry Duck moves images between your nodes, so it deserves a careful read
before you deploy it. This page says what each part can touch, what protects
it, and what to lock down.

## What the worker can touch

The worker runs as root (for the root-owned containerd socket and node
paths) with **no Linux capabilities**, no host PID namespace, the default
seccomp and AppArmor profiles, no privilege escalation and a read-only root
filesystem. It mounts:

| Node path | Access | Why |
|---|---|---|
| `/run/containerd/containerd.sock` | read-write | containerd's API and CRI: every image, layer and snapshot operation. |
| `/var/lib/containerd/io.containerd.content.v1.content` | read-only | Serve blobs without a round trip through the API (optional). |
| `/var/lib/containerd/io.containerd.content.v1.content/ingest` | read-write | Write blobs straight into the files of the writes the worker opens through containerd (`DIRECT_WRITES`, optional). |
| `/etc/containerd/config.toml` | read-only | Find containerd's root and check `config_path` for the mirror. |
| `/etc/containerd/certs.d` | read-write | The mirror's `hosts.toml` files. |
| `/var/lib/angryduck` | read-write | Rescue pins and image-usage history. |

It also mounts two Secrets as files: the registry credentials and the shared
token. The webhook token is mounted only in the controller.

Work that needs privileges on the node (unpacking layers, mounting
snapshots, writing files with their owners, modes and whiteouts) happens
inside containerd, which already has them.

**The one exception is opt-in**: [unpacking while blobs
arrive](stream-unpack.md) (`worker.streamUnpack.enabled`, off by default)
has the worker write layers into containerd's snapshots itself. It adds
`CAP_CHOWN`, `CAP_DAC_OVERRIDE`, `CAP_FOWNER`, `CAP_FSETID`, `CAP_MKNOD`,
`CAP_SETFCAP` and `CAP_SYS_ADMIN`, and mounts
`/var/lib/containerd/io.containerd.snapshotter.v1.overlayfs` read-write:
power over every image on the node. Everything on this page assumes it is
off.

The containerd socket is still root-equivalent on the node: anything that
can drive containerd can run a privileged container. That is inherent to a
tool that manages images, and it is the trust the worker keeps. What is
gone is the extra kernel attack surface on top of it. Control who can push
the worker image.

By default the worker shares the node's network (`worker.hostNetwork: true`),
so image bytes skip the pod network. It still holds no capabilities and no
host PID namespace: sharing the network gives it the node's addresses, not
more privilege. Its API listens on the node's own address only (`18081`), not
on every interface of the node, and the mirror on the node's loopback only
(`18082`). Set `worker.hostNetwork: false` to run it on the pod network,
where NetworkPolicy applies. Its only Kubernetes API permission is `get` on
its own DaemonSet, used on shutdown to tell an uninstall from a rollout.

## Trust boundaries

- **Workers serve image content to each other.** `/blobs/*`, `/snapshots/*`,
  `/spread/content/*` and `/mirror/content/*` hand out layers of any image
  on the node, private images included, to anyone holding the shared token.
  Without a token, rescue, spreading, propagation and the mirror stay off
  rather than serve unauthenticated.
- **Pull secrets guard the first pull into the cluster, not the copies.**
  With `MIRROR_RESOLVE_ENABLED`, a tag some node holds is served to any pod on
  any node, without that pod's pull secret ever reaching the registry, even
  when the registry refuses it or no longer has the tag (rescue does the same
  for pods already stuck). Where per-namespace registry permissions must hold
  inside the cluster, turn `MIRROR_RESOLVE_ENABLED` off: tags then resolve at
  the registry with the pod's own credentials.
- **Spread content is verified, never trusted.** A blob a worker fetches,
  from the registry or a peer, is committed only if its size and SHA-256
  match the digest the controller read from the registry; a mismatch is
  discarded on the spot. A blob streamed from a peer still receiving it is
  checked the same way on the receiver, whatever the source saw. The metadata a finalize carries is checked against
  its digests before anything is imported. Orders are refused unless their
  digest, size and job ID are well formed, and a fetch can't exceed 64 GiB. Traffic is plain HTTP between pod IPs; use a CNI with
  encryption between nodes if the network itself isn't trusted.
- **Direct writes never commit anything.** With `DIRECT_WRITES` the worker
  fills the data file of a write it opened itself through containerd, under
  its own lease and a ref no one else uses, and only containerd commits it,
  after reading the whole file and checking its size and SHA-256. Wrong,
  short or half-written bytes fail that check like a bad download and the
  write is aborted; a worker that dies half-way leaves an interrupted write
  that goes with its lease. Committed blobs stay read-only to the worker,
  and containerd and kubelet never depend on the worker for their own writes.
  The mount does let the worker write into other in-progress writes' files,
  a pull's included; containerd's digest check at commit still rejects
  anything altered there. Remove the mount (or set `DIRECT_WRITES=false`)
  to write through containerd's API only.
- **`/report`, `/pull` and `/pull/cancel` require the shared token**
  (`AUTH_MODE`, see [Configuration](configuration.md)).
  `/report` matters most: the address a worker reports is where rescue and
  propagation send the token, so an unauthenticated report could collect it.
  Without a token these endpoints refuse everyone, and rescue, propagation and the
  mirror stay off.
- **The webhook requires CI's own bearer token** (`angryduck-webhook-token`),
  separate from the shared token so a leaked CI variable can't talk to
  workers. Without the Secret it refuses every request and the controller
  logs a warning at startup. An IP allowlist on the gateway or ingress is a good extra layer.
- **Rescue doesn't check pull secrets.** A pod whose registry access was
  denied still gets the image when another node has it, so an expired secret
  doesn't stop it. It also means whoever can create pods can get any image
  the cluster's nodes hold.
- **Input is bounded and checked.** Request bodies have a size limit, and
  headers a time limit (`HTTP_HEADER_TIMEOUT_S`). An image reference that
  can't be valid is refused by the webhook (`400`) and never becomes a
  registry URL or a path under `certs.d`. Digests a registry sends must be
  whole sha256 digests.
- **`/status`, `/metrics` and `/healthz` are open** on both components.
  `/status` lists every node, its images and what is moving where. Keep the
  controller's Service inside the cluster: the `HTTPRoute` and the
  optional ingress expose only the webhook path, matched exactly.
- **On the node's network** (the default), port `18081` is open on the
  node's address to anything that can reach the node, and pod
  NetworkPolicy doesn't cover it. Everything on it except `/healthz`,
  `/metrics` and `/status` needs the shared token. Restrict it with a host
  firewall or your CNI's host policies (Cilium's
  `CiliumClusterwideNetworkPolicy` with a `nodeSelector`) to the nodes and
  your Prometheus. The mirror (`18082`) is on the loopback, so only
  processes on the node reach it, and it still needs containerd's token.
- **On the pod network** (`worker.hostNetwork: false`), NetworkPolicy
  applies. Ports `18081` and `18082` are on the pod IP. A policy can restrict
  `18081` to the Angry Duck pods and your Prometheus; containerd's traffic to
  `18082` comes from the node itself, which most CNIs (Calico included)
  always allow.
- **The mirror answers only containerd.** containerd sends a random per-pod
  token from `hosts.toml` (mode `0600`, root-only); any other pod gets `401`.
  The shared token doesn't open it. Peer fetches between mirrors go over the
  token-protected worker port. containerd is pointed at the mirror only
  while the mirror holds its port: if another process has it, the worker
  removes its `hosts.toml` files and pulls go straight to the registry.
- **containerd verifies blobs**, so a peer can't substitute content for a
  digest. Snapshots can't be verified by digest; see
  [Transfers](transfers.md#integrity).
- **The shared token can plant snapshots.** Whoever holds it can serve a
  receiver a snapshot with any content under a real layer's chainID.
  containerd then treats that layer as present and reuses it for every later
  pull of an image with that layer on that node, until the snapshot is
  removed. Treat the token like a credential for every node's image store:
  keep it in the Secret only, rotate it if it may have leaked (see
  [Operations](operations.md#rotating-the-token)), and keep
  `discard_unpacked_layers = false` so snapshots are rarely needed at all.

## Kubernetes permissions

- **Controller**: can list and watch pods cluster-wide, to find stuck pulls
  and follow rollouts; list and watch events, to read how long pods' image
  pulls took; and `get` Deployments, StatefulSets and DaemonSets, to know when
  a rollout is done. Nothing else, and it can change none of them.
  Event messages can name things about any workload; the controller asks only
  for kubelet's `Pulled` events on pods. With `POD_PULL_METRICS_ENABLED=false`
  you can drop `events` from the ClusterRole, and with
  `RELEASES_ENABLED=false` the `apps` rule. It mounts the registry pull secret to read manifests.
- **Worker**: `get` on its own DaemonSet and nothing else, used on shutdown
  to tell an uninstall from a rollout. It writes `hosts.toml` files under
  containerd's config directory and deletes images on its node.

## Credentials

- Seed pulls and spread's registry fetches go through containerd's CRI and
  content API, not through kubelet, so a pod's `imagePullSecrets` don't apply
  to them. They use only the dockerconfigjson at `REGISTRY_CREDENTIALS_PATH`,
  which the controller also uses to read manifests.
- The shared token is read once at startup. Rotating it means updating the
  Secret and restarting the controller and all workers; see
  [Operations](operations.md#rotating-the-token).

## Hardening checklist

- Create both token Secrets (the chart doesn't), each with at least 32
  random characters. Never run without them in production.
- Restrict the webhook route to your CI runners' addresses.
- Allow port `18081` only from the nodes and Prometheus: a host firewall or
  CNI host policy on the node's network, a NetworkPolicy on the pod network.
- Use a CNI that encrypts traffic between nodes if the network isn't trusted.
- Keep `discard_unpacked_layers = false`, so verified blobs travel instead of
  snapshots.
- Pin the worker image by version and control who can push it.

## Reporting a vulnerability

Please don't open a public issue. Report it privately through
[GitHub's security advisory form](https://github.com/hatam-abolghasemi/Angry-Duck/security/advisories/new),
with the version, what an attacker needs, and how to reproduce it. You'll get
an answer there, and a fix is released before the details are published.
