# Operations

## Status

The controller's `GET /status` is the quickest view of what Angry Duck is
doing:

```bash
kubectl -n angryduck port-forward svc/angryduck-controller 8080:8080 &

# Workers and their freshness
curl -s localhost:8080/status | jq '{fresh_count, workers: [.workers[] | {node_id, fresh}]}'

# Every image a node currently can't pull
curl -s localhost:8080/status | jq '.rescues'

# Every image being spread
curl -s localhost:8080/status | jq '.propagations[] | {image, have: (.have|length), missing, in_flight, failing}'
```

`rescues` lists, per stuck node and image, the pods, last result or error,
failures in a row and next attempt. `propagations` lists, per image, the nodes
that have it, are missing it, are receiving it, are still seeding, were
skipped, or are failing.

## Logs

Every decision is logged on one line, prefixed with the component and node.
Useful filters:

| Grep for | Shows |
|---|---|
| `rescuer:` | Stuck pulls found and rescue decisions (controller). |
| `propagator:` | Propagation progress and transfers ordered (controller). |
| `rescue image=` | Transfer plans and results (worker). |
| `image cleanup:` | Cleanup decisions and removed images (worker). |
| `mirror:` | Mirror setup and `hosts.toml` changes (worker). |

Set `LOG_LEVEL=debug` for per-image reporting decisions and the raw disk
utilization math.

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| Webhook returns `401` | CI sent no token or a wrong one, or the `angryduck-webhook-token` Secret was missing when the controller started: create it, then restart the controller. |
| Webhook returns `503` | No fresh workers. Check worker logs, `SELF_ADDRESS`, `NODE_EXPORTER_URL` and that the controller can reach port `18081`. |
| `angryduck_controller_seed_rankings_total` shows `repo` or `utilization` | The controller can't read the manifest. Add the registry to the `REGISTRY_CREDENTIALS_PATH` file. |
| Rescue or propagation never starts | The shared token is missing or shorter than 32 characters, or the controller can't list pods. The controller logs a warning at startup. |
| Workers report no disk usage | The worker log says where it reads it from at startup (`disk usage from statfs on ...`). Without containerd's content store mounted it falls back to node-exporter: check the mount (`CONTAINERD_ROOT`), or `NODE_EXPORTER_URL`. |
| Mirror never used, containerd logs `401` | A stale `hosts.toml` from a worker that died without SIGTERM; the next worker rewrites it within seconds. |
| Worker exits with `connecting to containerd` | The socket isn't mounted at `CONTAINER_RUNTIME_ENDPOINT`. Check the `containerd-sock` hostPath. |
| Worker exits with `containerd's socket ... was replaced` | containerd restarted (a package upgrade, needrestart, a config push) and this container still held its old socket. Expected: kubelet restarts the worker on the new socket within seconds. |
| Node shows `containerd_down` in the controller's `/status` | Its worker can't reach containerd. The node gets no work and serves no one until containerd answers again. |
| Most transferred layers are snapshots | containerd has `discard_unpacked_layers = true`. See [Transfers](transfers.md#integrity). |
| Mirror requests are all `miss` | containerd's `config_path` doesn't point at `MIRROR_CONTAINERD_CONFIG_DIR`, or peers have no blobs. |
| `image cleanup: ... nothing is removable` | Every image on the node is running, protected or being pulled. The disk needs attention beyond images. |
| Pod still pending after a successful rescue | kubelet waits for its backoff, up to 5 minutes. Delete the pod to retry now. |
| `CreateContainerError`: `failed to get reader from content store ... not found` or `failed to extract layer`, with `already present on machine` | The image is registered but can't start a container. The controller orders the node to repair it in place right away. See below. |

### An image is present but containers can't be created

kubelet's events alternate between `Container image ... already present on
machine` and `failed to create containerd container: error unpacking image:
failed to extract layer ...: failed to get reader from content store: content
digest ...: not found`. containerd has the image's name and metadata, but its
top layer isn't unpacked and the blob of some layer is gone, so nothing can
unpack it; kubelet, seeing the name, never pulls it again.

Before 1.8.12, a spread finalize or a rescue could leave this behind: the
controller counted a layer as being on the node from a layer scan up to a
minute old, kubelet or the cleanup removed the image it came with in the
meantime, containerd's import registered the name, and the unpack failed after
it. The worker logged `spread: registering image=... failed: unpacking ...`.
Imports now publish a name only once the image is unpacked, and every layer
counted as present is held under the transfer's lease.

From 1.8.13 the worker repairs it in place: only the missing or corrupted
pieces are fetched, from peers first, then the registry, and the image keeps
its name. The worker logs `image repair: image=... can't start containers
(...): repairing it in place`, then `repaired in ...: N metadata blob(s) and M
layer blob(s) fetched, X bytes from peers, Y from the registry`, and
`angryduck_worker_image_repairs_total{result="repaired"}` goes up. The
controller sends a repair order as soon as a pod's container fails to start
on it (`angryduck_controller_repair_orders_total`), and the periodic check
catches the rest within `IMAGE_REPAIR_INTERVAL_S`. While the image is broken,
the node leaves it out of its reports, so the controller neither counts the
node as having it nor offers it as a source.

When the repair can't get a piece (`not repaired: ... fetching ...`), no
peer holds it and the registry didn't serve it: the image stays, and the next
check tries again. `layer ... still fails to unpack after its blob was
replaced` means another containerd namespace on the node shares the corrupted
file: remove the image there (`sudo ctr -n <namespace> images rm <image>`).

To fix it by hand right away, on the node:

```bash
sudo crictl rmi <image>
```

## Sizing

### Controller

Against a simulated fleet of 150 nodes, each holding about 300 images and
9,000 layers, the controller used ~13m CPU and ~22 MiB steady, ~26 MiB right
after a restart. The defaults (20m / 150m CPU, 32 / 64 MiB memory) cover
that. Memory grows roughly linearly with the number of nodes and peaks after a
restart, when every worker resends its full layer inventory. Raise the request
and limit for much larger fleets; see [Recipes](recipes.md#a-large-fleet).

### Worker

On a node holding 304 images, 614 snapshots and 918 blobs, with containerd 2.2:

| | |
|---|---|
| CPU at steady state, worker and containerd together | ≈0.17% of a core |
| Memory really held at idle (`rss_anon`) | ~5–7 MiB |
| Peak during a 300 MB rescue | ~10 MiB |
| 300 MB rescue as blobs | ~3–4 s |
| 150 MiB layer rescued as a snapshot, on one CPU | ~10.5 s |
| 400 mirror requests | ~2 s |

- The worker's container memory (`kubectl top`,
  `angryduck_process_memory_bytes{kind="working_set"}`) is about 13 MiB higher
  than `rss_anon`: that is its own code, mapped from the binary, which the
  kernel can drop and reload. Size against `angryduck_process_memory_bytes{kind="rss_anon"}`.
- Serving blobs (to peers, the mirror, a rescue) reads them through the page
  cache, charged to the worker's pod. The worker gives those pages back once a
  blob has been idle for `PAGE_CACHE_RELEASE_AFTER_S` (30s), so its container
  memory returns to its idle level after a transfer instead of staying up to
  the size of what it served.
- With `DIRECT_WRITES`, a blob the worker writes passes through page cache
  charged to its pod: at most 16 MiB of it at a time, written back and let go
  as the transfer goes, and nothing once the blob is written. containerd's own
  read of the file before the commit caches it again, charged to containerd,
  as it was when containerd wrote it.
- A few seconds after a burst of work ends, worker and controller hand freed
  heap, and garbage the burst left that no collection has reached yet, back
  to the OS when more than 1 MiB is held, so after a burst memory returns to near its idle level. kubelet's
  probes (`/healthz`) and Prometheus' scrapes (`/metrics`) don't count as
  work: they arrive every few seconds and would keep putting it off.
- Snapshot shipping (only when no node has a layer's blob, as with
  `discard_unpacked_layers`) has containerd stage each layer once in its
  content store on each side, the price of the worker having no
  capabilities. The source's diff also compares the layer against everything
  below it, so it takes longer the bigger the image underneath.
- Unpacking, diffs and content writes happen inside containerd and are not
  counted in the worker's pod.
- Both binaries default to `GOGC=50` and set `GOMEMLIMIT` to 90% of their
  memory limit. Set `GOGC` in the environment to override.

## Upgrading

1. Read the [changelog](../CHANGELOG.md) for setting and metric changes.
2. If any node can't reach the registry, [bootstrap the new worker image
   there by hand](#bootstrapping-a-node-by-hand) first.
3. Optionally, let the running Angry Duck deliver the new worker image to
   every node first, so no worker waits on a pull when they all restart:

   ```bash
   curl -X POST https://<webhook host>/webhook/preheat \
     -H "Authorization: Bearer ${ANGRYDUCK_WEBHOOK_TOKEN}" -H 'Content-Type: application/json' \
     -d '{"image":"ghcr.io/hatam-abolghasemi/angry-duck-worker:<new version>"}'
   ```

   and upgrade once the Spread tab shows it on every node.
4. Bump the image tags (or `helm upgrade`) and apply. Every worker is
   replaced at once (`worker.updateStrategy`): they don't depend on each
   other, and nothing on a node waits for its worker. While a worker is
   away its mirror is too, and containerd pulls from the registry as it
   would without Angry Duck. The controller and workers are independent:
   the controller rebuilds its state from worker reports within seconds,
   and workers keep serving peers during a controller restart.

The controller's Deployment uses the `Recreate` strategy: its state lives in
memory, so two controllers side by side during an update would both give
orders. For the few seconds with none, a preheat webhook gets no answer (that
image is pulled from the registry, as without Angry Duck) and mirrors send
containerd straight to the registry. `rollingUpdate: null` in the manifests
drops the defaults an existing RollingUpdate Deployment carries, which
Kubernetes refuses next to `Recreate`.

## Rotating the token

The token is read once at startup. Update the Secret, then restart the
controller and every worker:

```bash
kubectl -n angryduck create secret generic angryduck-rescue-token \
  --from-literal=token=$(openssl rand -hex 32) --dry-run=client -o yaml | kubectl apply -f -
kubectl -n angryduck rollout restart deploy/angryduck-controller ds/angryduck-worker
```

Transfers fail while old and new pods disagree on the token, and resume once
the rollout completes.

## Bootstrapping a node by hand

A worker can't receive its own image. If a node can't reach the registry, a
new Angry Duck version gets stuck there and the DaemonSet rollout stops at
that node. Copy the worker image from a healthy worker that holds its blobs,
then delete the stuck pod so the DaemonSet recreates it with the image already
local. Workers listen on their pod IPs (the node's address on the node's
network); find a healthy one with
`kubectl -n angryduck get pods -o wide`.

Run this on the stuck node:

```bash
IMG=ghcr.io/hatam-abolghasemi/angry-duck-worker:1.16.1
SRC=<healthy-worker-pod-ip>:18081
TOKEN=<token from the angryduck-rescue-token secret>

# What the image consists of, and what this node already has
curl -sSf -H "Authorization: Bearer $TOKEN" \
  -d "{\"image\":\"$IMG\",\"platform\":\"linux/amd64\"}" http://$SRC/blobs/plan > /tmp/plan.json
sudo ctr -n k8s.io content ls -q > /tmp/have.txt
MISSING=$(jq -c --rawfile have /tmp/have.txt '[.blobs[].digest] - ($have | split("\n"))' /tmp/plan.json)

# Fetch only the missing blobs and import them
curl -sSf -H "Authorization: Bearer $TOKEN" \
  -d "{\"image\":\"$IMG\",\"platform\":\"linux/amd64\",\"digests\":$MISSING}" http://$SRC/blobs/export \
  | sudo ctr -n k8s.io images import --platform linux/amd64 /dev/stdin
```

Better still, do this before rolling out a new version to a cluster with such
a node.

## Uninstalling

`helm uninstall`, or `kubectl delete -f` on the DaemonSet (or the whole
directory), is enough.
Each worker, on SIGTERM, sees its DaemonSet gone and removes its
`hosts.toml` files, releases rescue pins, removes temporary snapshots and
base images, and deletes its state files. Images rescued or preheated onto
nodes stay: kubelet uses them. The empty `/var/lib/angryduck` directory
stays on each node.

If the worker can't reach the API server on shutdown, it keeps the state
files (a reinstall picks up from there); `hosts.toml` is removed either
way.
