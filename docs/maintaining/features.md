# Features, end to end

For each feature: where it starts, what state it keeps, how it shows, how it
fails, and the tests that hold it. What it does for a cluster is in the
feature's own page; this is the view from the code.

## Spread (`SPREAD_ENABLED`)

The main path: a pushed image reaches every eligible node blob by blob.

- **Starts:** `POST /webhook/preheat` (`controller/server.go`) →
  `spreadstart.go` reads the manifest and config in the background, with
  retries; a newer tag of the same repo supersedes a start still running.
- **Runs:** `controller/spreader.go` plans per blob: who fetches it from
  the registry (a few seeds, rarest layers first, lowest layers first with
  `SPREAD_BOTTOM_UP_ENABLED`), who gets it from which peer, how deep a
  streaming chain may go. Orders go to `POST /spread/fetch` on workers;
  workers answer `POST /spread/done`. The last step, `POST /spread/finalize`,
  hands over the image's metadata so the worker registers the image.
- **Worker side:** `worker/spread.go` accepts a fetch (or says the blob is
  here, or that it is already coming), writes it into containerd
  (`directwrite.go`), serves it to peers while it still arrives
  (`spreadstream.go`), and unpacks layers as they land
  (`spreadunpack.go`, `spreadparallel.go`, `streamunpack.go`,
  `spreadwhole.go`, `attach.go`, `landedextract.go`).
- **State:** the controller holds each running spread in memory; a spread
  that runs past its time expires. A worker holds a job's blobs under a
  containerd lease until finalize, or until the lease expires, and, with
  `SPREAD_RESUME_ENABLED`, the ingest each stopped transfer left, by blob
  (`partials`), until a transfer of the blob takes it, the blob lands or
  the job ends.
- **Shows:** Delivery and Image tabs; `angryduck_controller_spread*`,
  `angryduck_worker_spread*`, image history (`image_delivered`, `received_bytes`).
- **Fails:** a node that can't get a blob is left to kubelet (it pulls as it
  would have); a transfer slower than expected is restarted from a faster
  source (`spreadguard.go`); a node fuller than `PROPAGATE_MAX_UTILIZATION`
  gets nothing new. A transfer that stops part-way leaves its bytes, and the
  next transfer of the blob goes on from them (`resume.go`); a restart, or a
  peer copy of a blob still coming from the registry, takes the running
  transfer's ingest over once it has stopped writing (`spreadXfer.after`,
  `stopped`). The new transfer's feed is registered before the old one is
  stopped, so a stream reading the blob never finds it gone in between.
- **Tests:** `controller/spreader*_test.go`, `worker/spread*_test.go`
  (`spread_e2e_test.go` runs whole spreads over HTTP), `worker/resume_test.go`
  (resumes, take-overs, sources that can't skip, rejected bytes, ranges
  served), and the containerd integration tests
  (`containerd_spread_parallel_integration_test.go`,
  `containerd_stream*_integration_test.go`, `containerd_unpack_integration_test.go`,
  `containerd_resume_integration_test.go`).

### Unpacking as layers land

With `SPREAD_UNPACK_ENABLED`, a layer is unpacked as soon as it and the one
below it are here, so finalize has little left to do. Side by side
(`SPREAD_UNPACK_PARALLEL_ENABLED`) where containerd's snapshotter can rebase
(2.2+), one at a time otherwise. While the blob still arrives
(`SPREAD_UNPACK_STREAM_ENABLED`, opt-in) the worker writes the snapshot
itself: see [stream-unpack](../stream-unpack.md) for what that needs.

A layer is tried once even if the layer below isn't known to this spread:
the layer below is usually on the node already (a shared base). If it isn't,
containerd says so before anything is read (`errParentMissing`), and the
layer waits for it. Results: `angryduck_worker_spread_unpacks_total{result}`.

## Seeds and whole-image propagation (`PROPAGATE_ENABLED`)

The fallback for pushes whose manifest can't be read, and for images a
spread didn't cover.

- **Seeds:** `controller/ranker.go` picks the nodes that hold most of the
  image (and have room) and sends `POST /pull`; `worker/puller.go` pulls
  through CRI, as kubelet would.
- **Propagation:** `controller/propagator.go` copies whole images from node
  to node, `PROPAGATE_PER_SOURCE` at a time from each source.
- **Shows:** Delivery tab, Seeds and Propagation rows.
- **Tests:** `controller/ranker_test.go`, `propagator_test.go`,
  `worker/puller_test.go`.

## Mirror (`MIRROR_ENABLED`)

containerd's own pulls, kubelet's included, ask the worker first.

- **Starts:** the worker writes `hosts.toml` for each registry
  (`MIRROR_REGISTRIES`, and the ones it sees) and listens on
  `MIRROR_LISTEN_ADDR`.
- **Serves:** blobs and manifests this node holds; then a peer's, from the
  holders the controller lists (`GET /layers/holders`), including blobs
  still arriving there; else `404` and containerd goes to the registry.
- **Tags** (`MIRROR_RESOLVE_ENABLED`): the registry is asked first, with a
  short timeout; when it can't answer (down, refused, tag gone), the newest
  copy on the nodes is served (`controller/tags.go`). Real pulls stay with
  containerd.
- **Fails:** a controller that doesn't answer is left alone for a growing
  wait (`MIRROR_CONTROLLER_BACKOFF_MIN_MS` to `_MAX_MS`); a registry that
  doesn't answer, for `MIRROR_RESOLVE_UNREACHABLE_TTL_S`.
- **Shows:** Mirror & Registry tab; `angryduck_worker_mirror_*`.
- **Tests:** `worker/mirror*_test.go`.

## Rescue (`RESCUE_ENABLED`)

A pod stuck on a pull gets the image from a node that has it.

- **Starts:** the controller's pod watch (`kube/podwatch.go`) sees a
  container waiting on `ImagePullBackOff` or `ErrImagePull`;
  `controller/rescuer.go` finds its cause (registry missing the image,
  unreachable, refusing the pod's secret) and a source node.
- **Runs:** `worker/rescue.go` on the stuck node fetches the missing blobs
  from the source; only when no node has the blobs does it rebuild the image
  from a running container's snapshots.
- **Fails:** no source, or the copy fails: counted, retried after
  `RESCUE_RETRY_AFTER_S`, with failures in a row shown per node and image.
- **Shows:** Rescue & Repair tab; `angryduck_controller_rescue*`,
  `angryduck_worker_rescue*`; the Problems annotation.
- **Tests:** `controller/rescuer_test.go`, `worker/rescue_test.go`, the
  integration tests (a full rescue that ships a snapshot).

## Repair (`IMAGE_REPAIR_ENABLED`)

An image registered on a node but unable to start a container is fixed in
place: each broken piece (a blob, its metadata) is fetched on its own, from
peers first, then the registry. No whole-image deletion, no hashing passes.
If both fail, the image stays, is reported, and is retried on the next pass.

- **Code:** `worker/imagerepair.go`; image health in `blobship/health.go`.
- **Shows:** Rescue & Repair tab, Repair row; `angryduck_worker_broken_image`.
- **Tests:** `worker/imagerepair_test.go`,
  `containerd_repair_integration_test.go`.

## Cleanup (`GC_ENABLED`)

- **Code:** `worker/imagegc.go`. An image no container used for
  `GC_UNUSED_FOR_S` goes; above `GC_HIGH_UTILIZATION`, unused images go
  oldest first until `GC_LOW_UTILIZATION`. Images of running or crash-looping
  containers stay. When removals stop freeing space, cleanup stalls instead
  of removing more.
- **Retention copies** (`GC_RETENTION_ENABLED`): `controller/retainer.go`
  labels one copy of each image the cluster stopped running, on the node
  with the most room, for `GC_RETENTION_TTL_S`; the worker never removes it
  before it expires, disk pressure included.
- **Companions** (`COMPANION_ENABLED`): `controller/companions.go` finds
  sidecar images of app pods; workers keep them, removed last under pressure.
- **State:** each worker keeps image usage times in a small file under
  `RESCUE_STATE_DIR`, so a restart doesn't make every image look unused.
- **Shows:** Disk Cleanup tab; the Image tab's *On the nodes* row.
- **Tests:** `worker/imagegc_test.go`, `controller/retainer_test.go`,
  `companions_test.go` in both packages.

## Reports and inventory

- `worker/reporter.go` sends disk use, images and layer inventory deltas;
  `worker/ctdevents.go` follows containerd's events
  (`INVENTORY_EVENTS_ENABLED`) and kicks a report; `worker/layers.go` keeps
  the inventory.
- The controller's `state.go` and `layerindex` hold it. After a controller
  restart, workers resend their full inventory once.
- **Shows:** Overview's node table; Runtime tab, inventory events and the
  layer index.
- **Tests:** `worker/reporter_*_test.go`, `layers*_test.go`,
  `controller/inventory_test.go`, `layers_report_test.go`.

## Pod image pulls (`POD_PULL_METRICS_ENABLED`)

- **Starts:** `kube/events.go` watches events with
  `involvedObject.kind=Pod,reason=Pulled`, from now on: events from before the
  controller started aren't replayed. A watch that ends resumes where it
  stopped.
- **Runs:** `controller/podpulls.go` reads the duration kubelet wrote in the
  message ("including waiting": from `Pulling` to `Pulled`), looks the pod up
  in the rescuer's watch of Pending pods, else with one API call, and names its
  component (`kube/owner.go`).
- **State:** none.
- **Shows:** Impact tab, *Pod image pulls by component*; Image tab, *Pulls by
  Pods*; `angryduck_controller_pod_image_pull_seconds`.
- **Fails:** not allowed to watch events: a warning, and another try every 10
  minutes. A message kubelet words differently one day is skipped: no series,
  so check `parsePulled` first if the panels go empty after a Kubernetes
  upgrade.
- **Tests:** `controller/podpulls_test.go`, `kube/events_test.go`.

## Release times (`RELEASES_ENABLED`)

- **Starts:** an accepted preheat (`server.go`) is remembered for
  `RELEASE_WINDOW_S`. The watch of Pending pods, shared with the rescuer when
  rescue is on, hands every change to `controller/releases.go`; the first
  Pending pod of a Deployment, StatefulSet or DaemonSet that has the image and
  was created after the preheat starts a release.
- **Runs:** one watch per release, only on the pods with that version's label
  (`pod-template-hash`, `controller-revision-hash`: `Pod.Version`). Whenever
  all of them are Ready, one `get` of the workload says how many it wants
  (`kube/workload.go`). Whether the image was there comes from the nodes'
  reports, asked at the moment the pod is scheduled.
- **Ends:** as many pods Ready as wanted: `released`, at the last pod's own
  Ready time. A newer rollout, a deleted workload or `RELEASE_WINDOW_S`:
  `unfinished`. A pod older than the preheat: not a release, not counted.
- **State:** in memory. A restarted controller forgets the pushes it saw and
  the releases going on, and counts neither.
- **Shows:** Releases tab; `angryduck_controller_release*`; `releases` in
  `/status`; a log line at the start and the end of each.
- **Fails:** not allowed to `get` the workload: a warning per release, and
  nothing is counted.
- **Tests:** `controller/releases_test.go`, `kube/workload_test.go`.
