# Propagation

Once CI pushes an image, Angry Duck puts it on every eligible node, **blob by
blob**: every layer starts spreading between
nodes the moment any node has it, the registry serves each layer about
once, and no node waits for another to finish a whole image.

## How a push spreads

The controller reads the image's manifest and config from its registry (a
few KB, the same read [preheat](preheat.md) ranking uses), then keeps a
board of every layer: which nodes hold its blob, which are pulling it from
the registry, and which are receiving it from a peer.

The **blob is the unit**: a node receives any number of different blobs at
once, each at most once from the registry (north-south) and once from a
peer (east-west). Whenever a transfer ends, the controller hands out new
ones, within 50 ms (`WAKE_COALESCE_MS`), one new transfer per node per round until
nothing more fits, so the first node in line doesn't take every free
source:

- **East-west first.** A node lacking a layer that some node holds fetches
  it from that node. Its **lowest layer goes first** (`SPREAD_BOTTOM_UP_ENABLED`),
  the order it unpacks them in: the first layer to land can be unpacked at
  once, and each next one while the rest still arrive. With it off, the
  rarest layer goes first (fewest holders). A source serves
  `PROPAGATE_PER_SOURCE` transfers at a time. There is no cluster-wide cap
  and no per-receiver cap: that per-source limit is the only one, so every
  holder's link is used and the transfers in flight grow with the holders.
  Blobs up to `SPREAD_EXPRESS_MAX_MB` (32) have a budget of their own on
  each source, so a 30 MB layer isn't stuck behind a 300 MB one.
- **The registry only for what nobody has.** A registry pull is ordered
  only for a layer no node holds yet, at most `SPREAD_MAX_REGISTRY_PULLS`
  pulls at once cluster-wide (default: `RANK_TOP_N`). Nobody
  pulling a layer comes first, the bottom one first (the largest first with
  `SPREAD_BOTTOM_UP_ENABLED=false`). Every layer still starts early: the
  pulls run side by side, and a node pulling one streams it on.
- **No waiting on promises.** When every layer nobody holds is already
  being pulled, an idle node races the pull that has run longest, at most
  `SPREAD_RACE_PER_BLOB` (2) pulls per layer. A node with a bad route to the
  registry can't hold a heavy layer hostage.
- **Races end on the receiving node.** A node pulling a layer from the
  registry still gets it pushed from a peer as soon as a peer has it, if
  that should finish clearly sooner (below). The peer copy then takes the
  pull's bytes over and sends only the rest ([resuming](#transfers-that-stop-part-way)),
  instead of a second copy from byte 0. Where both copies do run (a
  late registry pull raced by another node's stream, controllers before
  1.9.0), the worker cancels the slower one as soon as either lands.
- **Registering the image.** When a node holds every layer (its blob, or
  its unpacked snapshot), the controller sends it the image's metadata it
  read from the registry, checked against its digests on arrival, and the
  node registers the image, unpacking whatever isn't unpacked yet (most
  layers already are: see below). Kubelet then finds it locally.
  Different images register side by side on a node; the same image one
  finalize at a time. How fast unpacking goes is up to the CPU and IO
  containerd gets.

Receivers are served in this order: nodes where a pod is already waiting
for the image, then the nodes that lack the fewest bytes.

## Streaming large blobs

A node still receiving a blob of `SPREAD_STREAM_MIN_MB` (32) or more is a
source for it too: a peer gets the bytes as they arrive there, instead of
waiting a whole transfer per hop. A 300 MB layer then reaches the second
node about when it reaches the first, not one transfer later.

- **The blob is still the unit.** Every receiver writes the whole blob and
  its containerd checks the digest at commit. The source reads the bytes
  from containerd's own ingest file, up to what containerd has written, so
  nothing is buffered or written twice.
- **Holders first.** A node that holds the blob is always preferred. A
  stream only goes to a node with no transfer of that blob yet, so the
  registry-versus-peer race works as before, and never around in a circle.
- **Chains.** A node streaming a blob streams it on too, so one blob can run
  down a line of nodes at once, each a fraction of a second behind the
  one before. `SPREAD_STREAM_MAX_DEPTH` caps the line; `0` (the default)
  caps it only by the number of nodes.
- **Joining, not racing.** A large blob whose registry pull is streamed on
  isn't raced from the registry: other nodes join the stream instead of
  splitting the registry's bandwidth, unless the pull is late (below).
  Blobs nobody streams are raced as before.
- **When the source stops.** If the source's own copy lands over its other
  path, the stream goes on from that copy. If its transfer fails, the stream
  is cut and the receiver reports it as the source's failure: the receiver
  isn't backed off, gets the blob elsewhere right away, and that source
  streams no more for the spread.
- **Slow-chain guard.** A chain is only as fast as its slowest node, so
  the controller watches for late transfers: running more than
  `SPREAD_SLOW_FACTOR` (2) times their expected time, which is the blob's
  size at the typical speed of their path, learned from finished
  transfers (30 s while none has finished yet, never before 5 s). It
  wakes up exactly when the next transfer would turn late.
  - *A late registry pull* that is streamed on is raced from the registry
    after all, by any node, those in its chain included. The pulling node
    also gets the blob pushed from the winner, and every stream from it
    moves to whichever of its copies is further ahead: the whole chain
    speeds up without starting over.
  - *A late stream* (a slow node somewhere up its chain) is offered a
    restart from a node that holds the blob, at most every 10 s, never
    from its own source, using one slot beyond `PROPAGATE_PER_SOURCE`.
    The receiver decides, because only it knows how far and how fast its
    stream is going: it restarts only if that should finish at least 25%
    sooner, judging its own link by its fastest finished transfer, or,
    without that history, keeping its stream while other transfers are
    coming in too (its link is then the limit, and a restart would only
    share it). A restart goes on from the bytes the late stream already
    has, so it only has to be faster for the rest.
- *A second copy that wouldn't help:* a node already receiving a blob
  over one path is offered it over the other only if that should finish
  clearly sooner, judged the same way; a peer copy then takes the running
  transfer's bytes over. A node at its own link's limit declines (asked
  again after 10 s) instead of splitting its link.
- **Mixed versions.** Workers say whether they stream in their reports. A
  worker without containerd's content store mounted, or older than 1.9.0,
  neither streams nor is streamed to.

```mermaid
sequenceDiagram
    participant C as Controller
    participant A as Node A
    participant B as Node B
    participant R as Registry

    C->>A: fetch L2 from registry
    C->>B: fetch L1 from registry
    B->>R: GET blob L1
    A->>R: GET blob L2 (slow)
    B-->>C: done L1
    C->>A: fetch L1 from B
    A->>B: GET /spread/content/L1
    Note over A: both at once: L2 from the registry, L1 from B
    C->>B: fetch L2 from registry (race: A is slow)
    B-->>C: done L2
    C->>A: fetch L2 from B
    Note over A: L2 lands from B: A cancels its own registry pull
    C->>A: finalize (metadata)
```

## Transfers that stop part-way

A transfer can stop before its blob is whole: the registry or a peer
drops the connection, a stream is cut because its source stopped, a late
transfer is restarted from a faster peer, or a peer copy takes over a slow
registry pull. Until 1.15.0 its bytes were thrown away and the next
transfer of the blob started from byte 0. Now they stay, and the next
transfer of the blob on that node, from any source, asks for the rest only
(a `Range` request) and goes on from there
(`SPREAD_RESUME_ENABLED`, on by default).

- **The blob is still the unit.** The controller still orders whole
  blobs; a resume lives inside one node's transfer of one blob. A blob's
  bytes are the same from every source, so the rest from one follows the
  start from another, and containerd checks the whole blob's digest at
  commit, as always. A blob that fails its check is aborted, and the next
  transfer starts from 0.
- **Taking over a running transfer.** A restart from a faster peer, or a
  peer copy of a blob still coming from the registry, stops the running
  transfer and takes its ingest over once it has stopped writing. A
  stream reading the blob meanwhile goes on across the hand-off. Only
  peers take over: a registry may not honour a range, and a race then
  keeps both copies running, as before.
- **Where the bytes stay.** In containerd's ingest, under the job's lease,
  as an interrupted pull's do. containerd counts what is there by hashing
  it when the next transfer opens it, then hashes the whole blob again at
  commit: CPU on the node, in place of the network.
- **Sources that can't skip.** A registry that ignores `Range`, or a peer
  before 1.15.0 (during a rollout), sends the whole blob: what was there
  is dropped and the transfer starts over, as before.
- **A blob containerd already has**, in another namespace on the node,
  is committed without fetching anything (before 1.15.0, a direct write
  of one failed).
- **Forgotten** when the blob lands, when the job ends (finalized, dropped
  or superseded: its lease goes, and the bytes with it), or after an hour.
- **Watching it:** `angryduck_worker_spread_resumed_bytes_total` counts
  bytes not fetched again; `angryduck_worker_spread_discarded_bytes_total`
  counts bytes received and thrown away, by reason. The Delivery tab's
  *Resumed & thrown-away bytes* row shows both.

## Unpacking as layers arrive

Unpacking a layer (decompressing it and writing its files) takes about as
long as receiving it. Done at the end, one layer after the other, it comes on
top of the whole transfer. So each node unpacks a layer as soon as its blob
and the layers below it are there, while the rest still arrive, and the image
is ready almost as soon as its last layer lands.

- **Bottom up, one at a time per image.** A layer is unpacked onto the
  snapshot of the layer below and committed under its chainID, exactly as
  containerd's own unpack does; a layer whose layer below isn't unpacked
  yet waits for it. Every fetch order says where its layer sits in the
  image, so the node needs nothing else.
- **Checked like containerd checks.** The unpacked layer is committed only
  if its uncompressed digest chains to the chainID the image's config
  names. Anything else is dropped, and the layer is left to the image's own
  unpack.
- **Finalize finishes the rest.** It waits for the layer still being
  unpacked (every layer, when they unpack [side by
  side](#unpacking-layers-side-by-side)), then containerd's unpack finds the
  unpacked layers and skips them. A layer the node held before the push (no fetch order for it), and
  everything above it, is unpacked there as before.
- **Held by the job's lease**, like the blobs, so nothing is collected before
  the image references it. A superseded or dropped job stops unpacking and
  its lease takes the work with it.
- **Side by side, where containerd can** (`SPREAD_UNPACK_PARALLEL_ENABLED`,
  on): see [below](#unpacking-layers-side-by-side).
- **While the blob still arrives**, optionally: with
  `SPREAD_UNPACK_STREAM_ENABLED=true` (off by default: it needs privileges),
  a layer is unpacked as its bytes come in, not once it has landed, and is
  ready about when its last byte is. See
  [Unpacking while blobs arrive](stream-unpack.md).
- `SPREAD_UNPACK_ENABLED=false` leaves all unpacking to finalize.
  `angryduck_worker_spread_unpacks_total{result}` counts layers unpacked
  early (`applied`), already unpacked (`present`) and left to finalize
  (`failed`).

## Unpacking layers side by side

Bottom up, one at a time, a large layer still waits for every layer below it
to be unpacked. Where containerd's snapshotter can commit a snapshot onto a
parent ("rebase": overlayfs in containerd 2.2 and later), a node unpacks
every layer as soon as its blob lands, side by side, and commits them bottom
up as each layer below is committed: the commits keep the order, the
unpacking doesn't wait. It is how containerd 2.2 unpacks in parallel itself
(its `max_concurrent_unpacks`, off by default), through the same API.
containerd still does the unpacking: the worker needs nothing new.

- **Found at startup.** The worker asks containerd whether its snapshotter
  has the capability, then commits a throwaway snapshot onto another and
  reads the parent back. Anything else, containerd 1.x included: one at a
  time, unless [unpacking while blobs arrive](stream-unpack.md) is on: then
  the worker stacks the layers itself, on any version. The startup log says which:
  `spread enabled: ... unpack_parallel=4`, or `unpacking layers one after
  another: ...` with the reason.
- **Checked as before**, and more: a layer is committed only if its content
  chains to its chainID onto the layer below, and after the commit its
  parent is read back. A containerd that dropped the parent would leave a
  wrong snapshot under that chainID: it is removed at once, and from then
  on layers are left to finalize's own unpack until the worker restarts
  (and probes again).
- **Whiteouts.** A layer unpacked with no parent is written as an overlay
  upper directory, so files it deletes from the layers below stay deleted
  (containerd issue 13030, which containerd's own parallel unpack fixed in
  2.2.3; the worker does it with any 2.2).
- **One difference, shared with containerd's own parallel unpack:** a
  directory a layer only implies (a file in it, no entry for the directory)
  gets default owner and mode instead of those of the layers below. Image
  builders (BuildKit, Docker) always write the entry. If yours are
  hand-made, set `SPREAD_UNPACK_PARALLEL_ENABLED=false`.
- **Finalize lets it finish.** The image usually finalizes while layers still
  unpack: all of them are unpacked and committed first. A finalize never
  waits for a slot other spreads hold: with none free, it unpacks one layer
  beyond them.
- **At most `SPREAD_UNPACK_PARALLEL_MAX` at once** on a node, across all
  spreads (default: a quarter of the node's CPUs, at least 2): the work runs
  in containerd, next to the node's workloads.
- With [unpacking while blobs arrive](stream-unpack.md) on too, the lowest
  layer still arriving is unpacked as its bytes come in, and the others
  side by side as they land.

Measured with containerd 2.2.1 on a 2-vCPU VM (two layers at once), a
3-layer, 980 MiB image spread to a node, first fetch order to image
registered, two runs each:

| Link per blob | One at a time | Side by side | While arriving | Both |
|---|---|---|---|---|
| 100 MiB/s | 10.1–10.7 s | 8.9–9.1 s | 7.6–7.7 s | 9.1–9.2 s |
| 400 MiB/s | 9.4–9.6 s | 7.2–7.4 s | 7.6–7.7 s | 7.1–7.7 s |

On two CPUs the CPU is the limit, so the two together do no better than
either alone; side by side gains with the CPUs a node has. Measure on your
own nodes (`bench/`).

## Blobs held until the image exists

Blobs arrive long before the image that references them, so each job's
blobs are held by a containerd lease on the node. The lease expires after
an hour on its own, so a crash or an abandoned job frees its blobs without
cleanup; a longer job moves them to a fresh lease halfway. Registering the
image ends the lease: from then on the image holds its blobs. A superseded
or expired job tells its nodes to drop theirs.

While a spread runs, the node's [mirror](mirror.md) already serves the
blobs it holds, so a pod scheduled there before the image is registered
pulls those layers locally.

## Fallbacks

- **No layer list.** If the image's manifest can't be read (no credentials
  for that registry, say), the push is seeded and propagated **whole**:
  `RANK_TOP_N` seeds pull the image, then nodes copy it from
  each other, each holder serving `PROPAGATE_PER_SOURCE` nodes at a time
  (3), so holders multiply each round. `SPREAD_ENABLED=false` or `RANK_BY_LAYERS=false` always works this
  way.
- **A layer the registry keeps failing on.** After three failed registry
  pulls of one layer, if some node has the whole image (holding that layer
  only as an unpacked snapshot, for instance), nodes lacking it get the whole
  image from there, [snapshots](transfers.md#snapshots) included. Without
  such a node, the registry is retried with backoff.

## Limits that apply

- Nodes matching `PROPAGATE_EXCLUDE_NODE_SUBSTRINGS` never receive, but do
  serve what they hold.
- Nodes above `PROPAGATE_MAX_UTILIZATION` get nothing new until
  [image cleanup](image-cleanup.md) brings them down. The controller logs
  each such node once per spread, with its disk. The spread counts as
  **complete** once every node with room has the image; it then stays open
  quietly, so a full node still receives it once cleanup makes room, until
  a newer tag supersedes it or `PROPAGATE_WINDOW_S` runs out.
- A node that fails backs off `SPREAD_RETRY_AFTER_S`, doubling up to
  `SPREAD_BACKOFF_MAX_S`.
- A transfer runs at most `SPREAD_TRANSFER_TIMEOUT_S`. A worker that never
  reports back has that transfer forgotten a minute later.
- A newer tag of the same repo supersedes the spread.

## Watching it

```bash
curl -s localhost:8080/status | jq '.spreads[] | {image, complete, done: (.done|length), skipped, nodes: [.nodes[] | {node, missing_layers, transfers}]}'
```

The dashboard's **Delivery** tab shows every running spread, what each node
still lacks, and every transfer moving right now. See
[Observability](observability.md#grafana-dashboard) for the metrics.

## Settings

`SPREAD_ENABLED`, `SPREAD_MAX_REGISTRY_PULLS`, `SPREAD_RACE_PER_BLOB`,
`SPREAD_RETRY_AFTER_S`, `SPREAD_BACKOFF_MAX_S`, `SPREAD_TRANSFER_TIMEOUT_S`,
`SPREAD_STREAM_ENABLED`, `SPREAD_RESUME_ENABLED`, `SPREAD_STREAM_MIN_MB`, `SPREAD_STREAM_MAX_DEPTH`,
`SPREAD_EXPRESS_MAX_MB`, `SPREAD_SLOW_FACTOR`,
and from propagation `PROPAGATE_INTERVAL_S`, `PROPAGATE_WINDOW_S`,
`PROPAGATE_PER_SOURCE`,
`PROPAGATE_MAX_UTILIZATION`, `PROPAGATE_EXCLUDE_NODE_SUBSTRINGS`. The
whole-image fallback also uses `PROPAGATE_ENABLED` and
`PROPAGATE_SEED_TIMEOUT_*` and `PROPAGATE_MAX_CONCURRENT`. Spreading needs the shared token. See
[Configuration](configuration.md#spread).
