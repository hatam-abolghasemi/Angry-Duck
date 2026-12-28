// Package model holds the wire-format types shared between the Angry Duck
// controller and worker processes.
package model

import "time"

// WorkerReport is pushed periodically (default every 15s) by every worker to
// the controller. It carries just enough information for the controller to
// rank nodes by disk utilization and image locality, and to know how to
// reach the worker back.
type WorkerReport struct {
	NodeID      string  `json:"node_id"`
	Address     string  `json:"address"`     // host:port the controller can reach this worker's HTTP API on
	Utilization float64 `json:"utilization"` // 0.0-1.0, root filesystem usage ratio
	// ContainerdDown: the worker's last listing couldn't reach containerd.
	// The controller gives such a node no work and sends no one to it until
	// a report says otherwise. False from workers that predate it.
	ContainerdDown bool `json:"containerd_down,omitempty"`
	// Repos is the deduplicated set of bare repository identities (see
	// imageref.Repo) present locally on this node, across every tag and
	// alias form the runtime reports. It lets the controller prefer
	// pre-pulling a newly-pushed tag onto a node that already has some
	// older tag of the same repo, since most layers are typically shared
	// between tags of the same image. Omitted (nil/empty) is always safe
	// — the ranker just falls back to utilization-only ranking for that
	// node, identical to its behavior before this field existed.
	Repos []string `json:"repos,omitempty"`
	// Images is every full image reference present locally (tag form and
	// repo@digest form; bare "sha256:..." image IDs are dropped). The
	// controller's rescuer uses it to find a node that holds the exact
	// image a stuck pod needs. Omitted means "unknown", which only makes
	// this node ineligible as a rescue source.
	Images []string `json:"images,omitempty"`
	// Layers carries this node's layer inventory (see LayerSync). Nil
	// means "unchanged since the last acknowledged sync" — or, from a
	// worker that predates it, "unknown".
	Layers *LayerSync `json:"layers,omitempty"`
	// InventoryHash identifies Repos and Images. A worker leaves both out
	// when the controller's last ack echoed the same hash: the controller
	// already holds them. Empty from workers that predate it.
	InventoryHash string `json:"inventory_hash,omitempty"`
	// InventoryOmitted is set when Repos and Images were left out because
	// the controller already holds InventoryHash. Without it, empty lists
	// are a real (empty) inventory.
	InventoryOmitted bool `json:"inventory_omitted,omitempty"`
	// Streams says this worker serves a spread blob to peers while it is
	// still receiving it. Workers that predate it don't, and are only
	// sent peers once they hold a blob.
	Streams bool `json:"streams,omitempty"`
	// ImageState says InUse and Retained are reported: the worker's image
	// cleanup runs with retention on. Without it both are unknown, and the
	// node takes no part in retention. Like Repos and Images, InUse and
	// Retained are left out while InventoryOmitted.
	ImageState bool `json:"image_state,omitempty"`
	// InUse is every image a container on this node uses, by target
	// digest, with a name to fetch it by. Sorted by digest.
	InUse []ImageRef `json:"in_use,omitempty"`
	// Retained is the images this node keeps as their cluster's retention
	// copy: target digest to when the copy expires (Unix seconds).
	Retained map[string]int64 `json:"retained,omitempty"`
	// CompanionState says Companions is reported: the worker's cleanup
	// runs with companions on. Companions is every image this node runs
	// beside an app image in the same pod (see CompanionSet), with its
	// size, sorted by digest. Left out with the rest of the inventory
	// while InventoryOmitted.
	CompanionState bool       `json:"companion_state,omitempty"`
	Companions     []ImageRef `json:"companions,omitempty"`
	// AppRepos is the app repos of the companion set this worker holds,
	// sorted: a restarted controller learns them back from its workers.
	AppRepos []string `json:"app_repos,omitempty"`
	// CompanionsHash is the hash of the CompanionSet this worker holds
	// ("" none yet): the controller sends the set only when it differs.
	CompanionsHash string    `json:"companions_hash,omitempty"`
	Timestamp      time.Time `json:"timestamp"`
}

// ImageRef is one image as retention tracks it: the digest its names
// point at (an index or a manifest) and one of those names. Size is the
// image's size on the node in bytes, reported for companion images only
// (0: unknown).
type ImageRef struct {
	Digest string `json:"digest"`
	Name   string `json:"name"`
	Size   int64  `json:"size,omitempty"`
}

// CompanionSet is the cluster's companion images, as the controller sends
// them to workers in a report ack: the target digests image cleanup keeps
// on every node (no age rule; removed last under disk pressure), and the
// app repos (those CI preheats) workers use to tell companions apart. Hash
// identifies the set; a worker echoes the one it holds in CompanionsHash.
// Only a Ready set counts: a controller that just started hasn't heard
// from every node yet, and workers keep the set they hold (saved on the
// node) until it has. A worker holding none takes the app repos of a set
// that isn't ready, to start reporting.
type CompanionSet struct {
	Hash     string   `json:"hash"`
	Ready    bool     `json:"ready,omitempty"`
	Digests  []string `json:"digests,omitempty"`
	AppRepos []string `json:"app_repos,omitempty"`
}

// CompanionStatus is one companion image, for /status.
type CompanionStatus struct {
	Image   string   `json:"image"`
	Digest  string   `json:"digest"`
	Size    int64    `json:"size,omitempty"`
	Running []string `json:"running"`          // nodes where a pod runs it beside an app image
	Kept    bool     `json:"kept"`             // within COMPANION_MAX_MB: spread and kept everywhere
	Reason  string   `json:"reason,omitempty"` // why not kept
}

// RetainOrder tells a worker to keep an image as the cluster's retention
// copy until Until (Unix seconds), or, with Until 0, that it no longer
// is (POST /images/retain). 200: done; 404: no image with that digest is
// registered here; 409: retention is off on this node.
type RetainOrder struct {
	Digest string `json:"digest"`
	Until  int64  `json:"until"`
}

// RetentionStatus is the controller's view of one retention copy, for
// /status.
type RetentionStatus struct {
	Digest   string    `json:"digest"`
	Image    string    `json:"image"`
	Node     string    `json:"node,omitempty"` // empty: no node holds it yet
	UnusedAt time.Time `json:"unused_at"`
	Until    time.Time `json:"until"`
	Copying  bool      `json:"copying,omitempty"`
}

// LayerSync is one step of a worker's layer inventory: every blob digest
// in its containerd content store and every committed snapshot (chainID)
// in its snapshotter. A layer counts as present on a node if either its
// blob or its snapshot is there, which is what makes the inventory work
// whatever discard_unpacked_layers is set to.
//
// It is sent as a delta. The worker numbers each version it sends (Seq)
// and names the version the delta applies on (Base). The controller
// applies a delta only when it holds exactly Base under the same Epoch;
// otherwise it asks for a full resync in its ack. A Full sync replaces
// everything the controller holds for the node.
type LayerSync struct {
	Epoch    string   `json:"epoch"` // random per worker process; a restart starts a new one
	Seq      uint64   `json:"seq"`
	Base     uint64   `json:"base,omitempty"`
	Full     bool     `json:"full,omitempty"`
	AddBlobs []string `json:"add_blobs,omitempty"`
	DelBlobs []string `json:"del_blobs,omitempty"`
	AddSnaps []string `json:"add_snaps,omitempty"`
	DelSnaps []string `json:"del_snaps,omitempty"`
}

// ReportAck is returned to a worker after it submits a report.
type ReportAck struct {
	Accepted bool `json:"accepted"`
	// LayersSeq is the layer inventory version the controller now holds
	// for this node (0: none).
	LayersSeq uint64 `json:"layers_seq,omitempty"`
	// LayersResync asks the worker to send a full layer sync next time,
	// because the delta it sent doesn't apply to what the controller holds
	// (a controller restart, say).
	LayersResync bool `json:"layers_resync,omitempty"`
	// InventoryHash is the hash of the inventory the controller holds for
	// this worker; the worker may omit an unchanged inventory while it
	// matches. Empty from controllers that predate it, which always need
	// the full inventory.
	InventoryHash string `json:"inventory_hash,omitempty"`
	// Companions is the cluster's companion images, sent when the worker's
	// CompanionsHash differs and the controller has heard from every node
	// since it started. Nil: keep what you hold.
	Companions *CompanionSet `json:"companions,omitempty"`
}

// PreheatRequest is the payload the CI/CD pipeline sends right after
// `docker push`, asking Angry Duck to pre-pull the freshly pushed image onto
// some low-utilization nodes ahead of / alongside the GitOps sync.
type PreheatRequest struct {
	Image string `json:"image"`
}

// PreheatResponse tells the caller what the controller decided to do.
// With spreading on, the spread starts in the background (Status
// "spreading") and OrderedNodes is empty: the seeds are picked once the
// image's manifest is read.
type PreheatResponse struct {
	Accepted     bool     `json:"accepted"`
	Reason       string   `json:"reason,omitempty"`
	Status       string   `json:"status,omitempty"`
	TargetImage  string   `json:"target_image,omitempty"`
	OrderedNodes []string `json:"ordered_nodes,omitempty"`
}

// PullOrder is what the controller sends to a specific worker's /pull
// endpoint, instructing it to pull an image locally.
type PullOrder struct {
	Image     string    `json:"image"`
	OrderedAt time.Time `json:"ordered_at"`
}

// PullAck is the worker's synchronous response to a pull order. The actual
// pull happens asynchronously; this just confirms the order was accepted.
type PullAck struct {
	Accepted bool   `json:"accepted"`
	Reason   string `json:"reason,omitempty"`
}

// WorkerStatus is a read-only snapshot of a worker's state, used by the
// controller's /status debug endpoint.
type WorkerStatus struct {
	NodeID      string    `json:"node_id"`
	Address     string    `json:"address"`
	Utilization float64   `json:"utilization"`
	Repos       []string  `json:"repos,omitempty"`
	LastSeen    time.Time `json:"last_seen"`
	Fresh       bool      `json:"fresh"`
	// ContainerdDown: the worker reported containerd unreachable; the node
	// counts as not fresh until it reports otherwise.
	ContainerdDown bool `json:"containerd_down,omitempty"`
	// Layer inventory size, when the node has sent one.
	LayersKnown bool `json:"layers_known"`
	Blobs       int  `json:"blobs,omitempty"`
	Snapshots   int  `json:"snapshots,omitempty"`
}

// ControllerStatus is the full debug snapshot served at /status.
type ControllerStatus struct {
	Workers      []WorkerStatus      `json:"workers"`
	FreshCount   int                 `json:"fresh_count"`
	TargetImage  string              `json:"target_image,omitempty"`
	TargetSetAt  *time.Time          `json:"target_set_at,omitempty"`
	Rescues      []RescueStatus      `json:"rescues,omitempty"`
	Propagations []PropagationStatus `json:"propagations,omitempty"`
	Spreads      []SpreadStatus      `json:"spreads,omitempty"`
	Companions   []CompanionStatus   `json:"companions,omitempty"`
	Retention    []RetentionStatus   `json:"retention,omitempty"`
	Releases     []ReleaseStatus     `json:"releases,omitempty"`
}

// ReleaseStatus is one component rolling out an image CI just pushed.
type ReleaseStatus struct {
	Namespace   string    `json:"namespace"`
	Kind        string    `json:"kind"` // Deployment, StatefulSet or DaemonSet
	Name        string    `json:"name"`
	Image       string    `json:"image"`
	PushedAt    time.Time `json:"pushed_at"`
	StartedAt   time.Time `json:"started_at"`   // its first new pod was created
	Pods        int       `json:"pods"`         // new pods seen so far
	PodsWaiting int       `json:"pods_waiting"` // of them, waiting for the image now
}

// PropagationStatus is the propagator's view of one image being spread.
type PropagationStatus struct {
	Image     string    `json:"image"`
	StartedAt time.Time `json:"started_at"`
	EndsAt    time.Time `json:"ends_at,omitempty"`   // zero: no window, runs until complete or superseded
	Have      []string  `json:"have"`                // eligible nodes that have it
	Missing   []string  `json:"missing"`             // eligible nodes still without it
	InFlight  []string  `json:"in_flight"`           // nodes receiving it right now
	Seeding   []string  `json:"seeding,omitempty"`   // seeds still pulling it from the registry
	Skipped   []string  `json:"skipped,omitempty"`   // nodes left out (excluded or too full)
	Failing   []string  `json:"failing,omitempty"`   // nodes whose last attempt failed
	Companion bool      `json:"companion,omitempty"` // a companion image, kept on every node
}

// RescueStatus is the rescuer's view of one image one node can't pull.
type RescueStatus struct {
	Node                string    `json:"node"`
	Image               string    `json:"image"`
	Pods                []string  `json:"pods"`
	Cause               string    `json:"cause"`       // why the pull failed: missing, denied, unreachable, other
	StuckSince          time.Time `json:"stuck_since"` // when the rescuer first saw it
	InFlight            bool      `json:"in_flight"`
	LastResult          string    `json:"last_result,omitempty"`
	LastError           string    `json:"last_error,omitempty"`
	ConsecutiveFailures int       `json:"consecutive_failures"`
	NextAttempt         time.Time `json:"next_attempt"`
}

// RescueSource is a peer worker that holds the image a rescue needs.
type RescueSource struct {
	NodeID  string `json:"node_id"`
	Address string `json:"address"`
}

// RescueOrder is what the controller sends to the /rescue endpoint of the
// worker on the node whose pod is stuck in ImagePullBackOff. The worker
// tries Sources in order until one of them ships the image.
type RescueOrder struct {
	Image   string         `json:"image"`
	Sources []RescueSource `json:"sources"`
	// Reason is "rescue" (a pod is stuck on this node) or "propagate" (the
	// image is being spread after a push). Only used for logs and metrics.
	Reason string `json:"reason,omitempty"`
}

// RepairOrder is what the controller sends to the /repair endpoint of the
// worker on a node where a container failed to start on an image that is
// registered there but can't be unpacked. The worker repairs it in place
// in the background; /repair answers at once.
type RepairOrder struct {
	Image string `json:"image"`
	// Reason is the container's error as kubelet reported it. It may name
	// a layer that failed to unpack, whose blob is then replaced.
	Reason string `json:"reason,omitempty"`
}

// RescueResult is the target worker's answer to a RescueOrder. /rescue is
// synchronous: it returns once the image is imported, or every source has
// failed.
type RescueResult struct {
	OK        bool   `json:"ok"`
	Source    string `json:"source,omitempty"` // node that shipped the image
	Blobs     int    `json:"blobs"`            // blobs shipped (missing ones only)
	Snapshots int    `json:"snapshots"`        // layers shipped as snapshot directories
	Bytes     int64  `json:"bytes"`            // bytes received over the wire
	Error     string `json:"error,omitempty"`
}

// BlobPlanRequest asks a source worker which blobs make up image for one
// platform (served at /blobs/plan).
type BlobPlanRequest struct {
	Image    string `json:"image"`
	Platform string `json:"platform"` // "os/arch[/variant]", e.g. "linux/amd64"
}

// SnapshotExportRequest asks a source worker to stream one layer's
// snapshot as a gzip-compressed tar (served at /snapshots/export).
// ChainID must be a layer of the image's plan; anything else is refused.
//
// Format is the tar format the receiver wants (blobship.FormatOCILayer
// from 1.8.6 on). Receivers before 1.8.6 leave it empty and get the overlayfs
// directory format they apply themselves.
type SnapshotExportRequest struct {
	Image    string `json:"image"`
	Platform string `json:"platform"`
	ChainID  string `json:"chain_id"`
	Format   string `json:"format,omitempty"`
}

// BlobExportRequest asks a source worker to stream a partial OCI archive
// holding only Digests (served at /blobs/export). Every digest must belong
// to the image's plan; anything else is refused.
type BlobExportRequest struct {
	Image    string   `json:"image"`
	Platform string   `json:"platform"`
	Digests  []string `json:"digests"`
}

// Holder is a worker that holds a blob, as /layers/holders returns it.
// Arriving marks one still receiving it in a spread: it streams the blob
// from /spread/content as the bytes land, not from /mirror/content.
type Holder struct {
	NodeID   string `json:"node_id"`
	Address  string `json:"address"`
	Arriving bool   `json:"arriving,omitempty"`
}

// TagHolders is the controller's answer to a mirror resolving a tag
// (/images/tag): how many fresh nodes hold it and, when asked for, the
// digest the newest of their copies points at.
type TagHolders struct {
	Holders int    `json:"holders"`
	Digest  string `json:"digest,omitempty"`
	// Nodes, with Digest, are the fresh nodes holding the tag: the mirror
	// asks them directly for that image's content the layer inventory
	// doesn't place (not reported yet, or after a controller restart).
	Nodes []Holder `json:"nodes,omitempty"`
}

// TagTarget is what a tag points at on one node, and since when
// (a worker's /mirror/tag).
type TagTarget struct {
	Digest  string    `json:"digest"`
	Updated time.Time `json:"updated"`
}

// Spread: an image is spread blob by blob. The controller assigns each
// node at most one registry pull and one peer transfer at a time, each
// for one blob, and the node reports back as each finishes. When a node
// holds every layer, the controller sends it the image's few KB of
// metadata to register it (SpreadFinalize).

// Spread transfer paths.
const (
	SpreadPathRegistry = "registry" // north-south: from the image's registry
	SpreadPathPeer     = "peer"     // east-west: from another node
)

// SpreadFetch orders a worker to fetch one blob (POST /spread/fetch).
type SpreadFetch struct {
	Job    string  `json:"job"`
	Image  string  `json:"image"` // the registry repository to pull from, for SpreadPathRegistry
	Digest string  `json:"digest"`
	Size   int64   `json:"size"`
	Path   string  `json:"path"`
	Peer   *Holder `json:"peer,omitempty"` // for SpreadPathPeer
	// Stream: Peer is still receiving the blob itself and streams it on.
	// A failure on its side is reported with SpreadDone.Upstream.
	Stream bool `json:"stream,omitempty"`
	// ID names this transfer; the worker echoes it in SpreadDone.
	ID string `json:"id,omitempty"`
	// Replace: if this blob is already coming over this path, restart it
	// from Peer only when that should clearly finish sooner, judged from
	// how far and how fast the running transfer is and ExpectRate (bytes
	// per second from Peer). Otherwise the worker keeps it (409, Kept).
	Replace    bool    `json:"replace,omitempty"`
	ExpectRate float64 `json:"expect_rate,omitempty"`
	// Unpack lets the node unpack the blob as soon as it and the layers
	// below it are here, instead of all at once at finalize. Workers
	// before 1.12.0 ignore it.
	Unpack *SpreadUnpack `json:"unpack,omitempty"`
}

// SpreadUnpack places a layer blob in its image: the chainID its snapshot
// is committed under, the chainID of the layer below ("" for the bottom
// layer), and the blob's media type (its compression).
type SpreadUnpack struct {
	ChainID   string `json:"chain_id"`
	Parent    string `json:"parent,omitempty"`
	MediaType string `json:"media_type"`
}

// SpreadFetchAck is the worker's immediate answer to a SpreadFetch.
// Accepted: the transfer started, a SpreadDone follows. Present: the
// blob is already here. Neither: the slot for that path is busy.
type SpreadFetchAck struct {
	Accepted bool   `json:"accepted"`
	Present  bool   `json:"present,omitempty"`
	Kept     bool   `json:"kept,omitempty"` // a Replace declined: the running transfer finishes sooner
	Reason   string `json:"reason,omitempty"`
}

// Spread results, in SpreadDone.Result.
const (
	SpreadResultOK        = "ok"
	SpreadResultFailed    = "failed"
	SpreadResultCancelled = "cancelled" // the blob arrived by the other path first, or the job was dropped
)

// SpreadDone is a worker's report that one transfer ended (POST
// /spread/done on the controller).
type SpreadDone struct {
	Node    string  `json:"node"`
	Job     string  `json:"job"`
	Digest  string  `json:"digest"`
	Path    string  `json:"path"`
	Result  string  `json:"result"`
	Error   string  `json:"error,omitempty"`
	Bytes   int64   `json:"bytes"`
	Seconds float64 `json:"seconds"`
	// Upstream: a streamed fetch failed because the peer's own transfer
	// of the blob stopped, not because of this node.
	Upstream bool `json:"upstream,omitempty"`
	// ID is SpreadFetch.ID, from workers that have it.
	ID string `json:"id,omitempty"`
}

// SpreadFinalize hands a node that holds every layer the image's metadata
// blobs (index, manifest, config), so it registers and unpacks the image
// (POST /spread/finalize). Metadata digests are checked on arrival.
type SpreadFinalize struct {
	Job      string            `json:"job"`
	Image    string            `json:"image"`
	TopType  string            `json:"top_type"`
	TopDig   string            `json:"top_digest"`
	TopSize  int64             `json:"top_size"`
	Metadata map[string][]byte `json:"metadata"`
}

// SpreadFinalizeResult is the worker's answer to a SpreadFinalize.
type SpreadFinalizeResult struct {
	OK    bool   `json:"ok"`
	Error string `json:"error,omitempty"`
}

// SpreadDrop tells a worker a job is over for it: cancel its transfers
// and release the blobs held for it (POST /spread/drop).
type SpreadDrop struct {
	Job string `json:"job"`
}

// SpreadStatus is the controller's view of one image being spread, for
// /status.
type SpreadStatus struct {
	Image     string             `json:"image"`
	Job       string             `json:"job"`
	StartedAt time.Time          `json:"started_at"`
	Complete  bool               `json:"complete,omitempty"` // every node with room has it; open only for full ones
	Layers    int                `json:"layers"`
	Bytes     int64              `json:"bytes"`
	Done      []string           `json:"done"`
	Skipped   []string           `json:"skipped,omitempty"`
	Nodes     []SpreadNodeStatus `json:"nodes,omitempty"` // nodes not done yet
}

// SpreadNodeStatus is one node still working on a spread.
type SpreadNodeStatus struct {
	Node          string `json:"node"`
	MissingLayers int    `json:"missing_layers"`
	MissingBytes  int64  `json:"missing_bytes"`
	Registry      string `json:"registry,omitempty"` // a blob being pulled from the registry (first of Transfers)
	Peer          string `json:"peer,omitempty"`     // a blob being received from a peer (first of Transfers)
	PeerFrom      string `json:"peer_from,omitempty"`
	Finalizing    bool   `json:"finalizing,omitempty"`
	Failures      int    `json:"failures,omitempty"`
	// Every transfer running to this node: blob (or "image"), path, source.
	Transfers []SpreadTransferStatus `json:"transfers,omitempty"`
}

// SpreadTransferStatus is one transfer running to a node.
type SpreadTransferStatus struct {
	Blob   string `json:"blob"`
	Path   string `json:"path"`
	From   string `json:"from"`
	Stream bool   `json:"stream,omitempty"` // From is still receiving the blob and streams it on
}
