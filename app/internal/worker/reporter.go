package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"angryduck/internal/imageref"
	"angryduck/internal/logging"
	"angryduck/internal/memlimit"
	"angryduck/internal/model"
	"angryduck/internal/sharedtoken"
)

// Reporter periodically scrapes node-exporter and pushes disk utilization,
// plus this node's local image inventory, to the controller.
type Reporter struct {
	nodeID         string
	selfAddress    string
	metricsURL     string
	disk           func() (UtilizationResult, error) // nil: node-exporter at metricsURL
	eventsLive     atomic.Bool                       // containerd's events are followed: ticks reuse the listing
	controllerURL  string
	token          string // sent on reports; "" sends none
	interval       time.Duration
	inventory      *Inventory
	httpClient     *http.Client
	kick           chan struct{}
	layers         *LayerTracker          // nil: no layer inventory (no containerd, or turned off)
	exclude        func() map[string]bool // names to leave out of reports (broken images)
	streams        bool                   // spread streams blobs still arriving (see Spread.Streams)
	containerdDown bool                   // the last listing couldn't reach containerd (Run goroutine only)

	// ackedInv is the inventory hash the controller last confirmed it
	// holds. While it matches, reports leave the lists out. Only the Run
	// goroutine touches it.
	ackedInv string

	// Image state for retention (see SetImageState); stateOn once the
	// cleanup reports it at all.
	stateMu  sync.Mutex
	stateOn  bool
	inUse    []model.ImageRef
	retained map[string]int64

	// Companion images (see SetCompanions): compOn once the cleanup
	// reports them; it and onCompanions are under stateMu. compHash, the
	// hash of the set the controller last sent, belongs to the Run
	// goroutine.
	compOn       bool
	companions   []model.ImageRef
	appRepos     []string
	compHash     string
	onCompanions func(model.CompanionSet)
}

// SetCompanions hands the reporter the companion images running here and
// the app repos of the set held (the image cleanup's companion state), and
// sends a report right away. The slices are kept as given, never modified.
func (rp *Reporter) SetCompanions(refs []model.ImageRef, appRepos []string) {
	rp.stateMu.Lock()
	rp.compOn, rp.companions, rp.appRepos = true, refs, appRepos
	rp.stateMu.Unlock()
	rp.Kick()
}

// OnCompanions registers fn to take each companion set the controller
// sends (the image cleanup's SetCompanions).
func (rp *Reporter) OnCompanions(fn func(model.CompanionSet)) {
	rp.stateMu.Lock()
	rp.onCompanions = fn
	rp.stateMu.Unlock()
}

func (rp *Reporter) companionHook() func(model.CompanionSet) {
	rp.stateMu.Lock()
	defer rp.stateMu.Unlock()
	return rp.onCompanions
}

// SetImageState hands the reporter this node's in-use images and
// retention copies (the image cleanup's OnState), and sends a report
// right away. The slices and map are kept as given and never modified.
func (rp *Reporter) SetImageState(inUse []model.ImageRef, retained map[string]int64) {
	rp.stateMu.Lock()
	rp.stateOn, rp.inUse, rp.retained = true, inUse, retained
	rp.stateMu.Unlock()
	rp.Kick()
}

func (rp *Reporter) imageState() (on bool, inUse []model.ImageRef, retained map[string]int64, compOn bool, companions []model.ImageRef, appRepos []string) {
	rp.stateMu.Lock()
	defer rp.stateMu.Unlock()
	return rp.stateOn, rp.inUse, rp.retained, rp.compOn, rp.companions, rp.appRepos
}

// SetStreams makes reports tell the controller this node streams spread
// blobs it is still receiving. Call before Run.
func (rp *Reporter) SetStreams(on bool) { rp.streams = on }

// SetLayerTracker makes reports carry this node's layer inventory.
func (rp *Reporter) SetLayerTracker(t *LayerTracker) { rp.layers = t }

// SetExclude makes reports leave out the image names fn returns: images
// registered here that can't start a container. The controller must not
// count this node as holding them, as a target already served or as a
// source for others.
func (rp *Reporter) SetExclude(fn func() map[string]bool) { rp.exclude = fn }

// SetToken makes reports carry the shared token. Call before Run.
func (rp *Reporter) SetToken(token string) { rp.token = token }

// NewReporter builds a reporter. Each report carries this node's local
// images, so the controller can rank preheat targets by image locality
// (see internal/controller/ranker.go's rankByLocality): pulling a new tag
// onto a node that already has an older tag of the same repo is typically
// far cheaper than a cold pull. The listing comes from inv, the shared
// Inventory, so a report right after a recent listing reuses it.
func NewReporter(nodeID, selfAddress, metricsURL, controllerURL string, interval time.Duration, inv *Inventory) *Reporter {
	return &Reporter{
		nodeID:        nodeID,
		selfAddress:   selfAddress,
		metricsURL:    metricsURL,
		controllerURL: controllerURL,
		interval:      interval,
		inventory:     inv,
		httpClient:    &http.Client{Timeout: 5 * time.Second},
		kick:          make(chan struct{}, 1),
	}
}

// Kick asks for one report right now instead of at the next tick. Used
// after a preheat pull succeeds, so the controller's repo-locality view of
// this node (used to prefer it for a later preheat of the same repo) is
// fresh immediately rather than up to REPORT_INTERVAL_S stale.
// Non-blocking; multiple kicks before the loop wakes collapse into one.
func (rp *Reporter) Kick() {
	select {
	case rp.kick <- struct{}{}:
	default:
	}
}

// Run blocks, reporting on every tick until ctx is done.
func (rp *Reporter) Run(ctx context.Context) {
	ticker := time.NewTicker(rp.interval)
	defer ticker.Stop()
	disk := "node-exporter " + rp.metricsURL
	if rp.disk != nil {
		disk = "statfs on containerd's content store"
	}
	logging.Infof("angryduck-worker[%s]: reporter started: interval=%s disk_usage=%s controller_url=%s",
		rp.nodeID, rp.interval, disk, rp.controllerURL)
	// Send one report immediately so the controller doesn't wait a full
	// interval to learn this worker exists.
	rp.reportOnce(0)
	for {
		select {
		case <-ctx.Done():
			logging.Infof("angryduck-worker[%s]: reporter stopping", rp.nodeID)
			return
		case <-ticker.C:
			maxAge := inventoryMaxAge(rp.interval)
			if rp.eventsLive.Load() {
				// Every change to the images arrives as an event and
				// kicks a report with a fresh listing: a tick is a
				// heartbeat, and reuses the last one.
				maxAge = liveListingMaxAge
			}
			rp.reportOnce(maxAge)
		case <-rp.kick:
			rp.reportOnce(0) // a pull just landed; the listing must include it
		}
	}
}

// liveListingMaxAge is how old a listing a heartbeat may reuse while
// containerd's events are followed: a safety net, as the layer inventory's
// resync is.
const liveListingMaxAge = 10 * time.Minute

// SetEventsLive says whether containerd's image events are being followed
// (InventoryWatch's live).
func (rp *Reporter) SetEventsLive(on bool) { rp.eventsLive.Store(on) }

// inventoryMaxAge is how old an image listing a regular report may reuse.
// Reports go out every REPORT_INTERVAL_S for liveness and disk usage, but
// the image set rarely changes between them, and every change this worker
// makes (a pull, a transfer) kicks a report with a fresh listing, and so
// does every pull or removal containerd announces (InventoryWatch),
// kubelet's included. Without that stream, kubelet's pulls show up within
// a minute.
func inventoryMaxAge(interval time.Duration) time.Duration {
	if m := interval / 2; m > time.Minute {
		return m
	}
	return time.Minute
}

// SetDiskUsage makes reports read disk usage from fn (statfs on
// containerd's content store) instead of node-exporter. Call before Run.
func (rp *Reporter) SetDiskUsage(fn func() (UtilizationResult, error)) { rp.disk = fn }

func (rp *Reporter) diskUsage() (UtilizationResult, error) {
	if rp.disk != nil {
		return rp.disk()
	}
	return FetchRootUtilization(rp.metricsURL, 5*time.Second)
}

// maxAckBody bounds the controller's answer to a report; the companion set
// is the only part that grows, by about 75 bytes per image.
const maxAckBody = 4 << 20

// reportOnce sends one report. listMaxAge lets a tick reuse a listing
// taken moments ago instead of running the same command again.
func (rp *Reporter) reportOnce(listMaxAge time.Duration) {
	defer memlimit.Soon() // the report and any listing are garbage now
	result, err := rp.diskUsage()
	if err != nil {
		logging.Warnf("angryduck-worker[%s]: failed to read disk usage: %v", rp.nodeID, err)
		return
	}

	// Log the actual math, not just the final ratio — the raw byte figures
	// make it obvious at a glance whether a suspicious utilization number
	// comes from real disk pressure or from something like node-exporter
	// reporting a filesystem that's much smaller than expected.
	logging.Debugf("angryduck-worker[%s]: computed root fs utilization: used=%.0f bytes, free=%.0f bytes, size=%.0f bytes, utilization=%.4f (%.1f%%)",
		rp.nodeID, result.UsedBytes, result.FreeBytes, result.SizeBytes, result.Utilization, result.Utilization*100)

	repos, images, listed := rp.localInventory(listMaxAge)
	var layers *model.LayerSync
	if rp.layers != nil {
		// A kick (listMaxAge 0) means an image just landed: rescan now.
		layers = rp.layers.Next(context.Background(), listMaxAge == 0)
	}

	report := model.WorkerReport{
		NodeID:         rp.nodeID,
		Address:        rp.selfAddress,
		Utilization:    result.Utilization,
		Layers:         layers,
		Streams:        rp.streams,
		Timestamp:      time.Now(),
		ContainerdDown: rp.containerdDown,
	}
	onCompanions := rp.companionHook()
	if onCompanions != nil {
		report.CompanionsHash = rp.compHash
	}
	stateOn, inUse, retained, compOn, companions, appRepos := rp.imageState()
	switch invHash := inventoryHash(repos, images, stateOn, inUse, retained, compOn, companions, appRepos); {
	case !listed:
		// No listing this time: keep whatever the controller holds
		// rather than telling it this node has no images.
		report.InventoryHash, report.InventoryOmitted = rp.ackedInv, true
	case invHash == rp.ackedInv:
		report.InventoryHash, report.InventoryOmitted = invHash, true
	default:
		report.Repos, report.Images, report.InventoryHash = repos, images, invHash
		report.ImageState, report.InUse, report.Retained = stateOn, inUse, retained
		report.CompanionState, report.Companions, report.AppRepos = compOn, companions, appRepos
	}
	body, err := json.Marshal(report)
	if err != nil {
		logging.Errorf("angryduck-worker[%s]: failed to marshal report: %v", rp.nodeID, err)
		return
	}

	url := rp.controllerURL + "/report"
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		logging.Errorf("angryduck-worker[%s]: failed to build report request: %v", rp.nodeID, err)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	sharedtoken.SetIfAny(req, rp.token)
	resp, err := rp.httpClient.Do(req)
	if err != nil {
		logging.Warnf("angryduck-worker[%s]: failed to push report to %s: %v", rp.nodeID, url, err)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		logging.Warnf("angryduck-worker[%s]: controller rejected report: status=%d", rp.nodeID, resp.StatusCode)
		return
	}
	var ack model.ReportAck
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxAckBody)).Decode(&ack); err != nil {
		ack = model.ReportAck{} // an old or odd controller: send everything next time
	}
	rp.ackedInv = ack.InventoryHash
	if ack.Companions != nil && onCompanions != nil {
		rp.compHash = ack.Companions.Hash
		onCompanions(*ack.Companions)
	}
	if rp.layers != nil {
		rp.layers.Ack(ack, layers)
		if layers != nil {
			logging.Debugf("angryduck-worker[%s]: layer sync full=%v seq=%d blobs=+%d/-%d snaps=+%d/-%d, controller holds seq=%d resync=%v",
				rp.nodeID, layers.Full, layers.Seq, len(layers.AddBlobs), len(layers.DelBlobs), len(layers.AddSnaps), len(layers.DelSnaps), ack.LayersSeq, ack.LayersResync)
		}
	}
	logging.Debugf("angryduck-worker[%s]: report accepted by controller: utilization=%.1f%%, repos=%d", rp.nodeID, result.Utilization*100, len(repos))
}

// localInventory asks the runtime for every local image reference once,
// and returns the deduplicated set of bare repo identities (for preheat
// locality ranking) plus every full reference except bare image IDs (for
// finding rescue sources). Bounded by how many images actually sit
// on this node — tens, not thousands — so this doesn't grow without
// bound over the node's lifetime.
//
// The listing comes from the shared Inventory — the only regular image
// listing the worker performs.
func (rp *Reporter) localInventory(listMaxAge time.Duration) (repos, images []string, ok bool) {
	refs, err := rp.inventory.Get(listMaxAge)
	if down := containerdUnreachable(err); down != rp.containerdDown {
		rp.containerdDown = down
		if down {
			logging.Warnf("angryduck-worker[%s]: containerd is unreachable: telling the controller to leave this node out until it's back", rp.nodeID)
		} else {
			logging.Infof("angryduck-worker[%s]: containerd is reachable again", rp.nodeID)
		}
	}
	if err != nil {
		logging.Warnf("angryduck-worker[%s]: failed to list local images for report: %v", rp.nodeID, err)
		return nil, nil, false
	}

	var skip map[string]bool
	if rp.exclude != nil {
		skip = rp.exclude()
	}
	seenRepo := make(map[string]struct{}, len(refs))
	seenImage := make(map[string]struct{}, len(refs))
	for _, ref := range refs {
		if ref == "" || strings.HasPrefix(ref, "sha256:") {
			continue // bare image ID: no name at all
		}
		if strings.HasPrefix(ref, tempImageHost) {
			continue // Angry Duck's own temporary name, gone in moments
		}
		if skip[ref] {
			continue // registered but broken: not an image this node has
		}
		if _, ok := seenImage[ref]; !ok {
			seenImage[ref] = struct{}{}
			images = append(images, ref)
		}
		if strings.Contains(ref, "@sha256:") {
			continue // digest-pinned alias: kept in images above, but not a tag for repo locality
		}

		repo := imageref.Repo(ref)
		if repo == "" {
			continue
		}
		if _, ok := seenRepo[repo]; ok {
			continue
		}
		seenRepo[repo] = struct{}{}
		repos = append(repos, repo)
	}
	sort.Strings(repos) // stable order, so an unchanged inventory hashes the same
	sort.Strings(images)
	return repos, images, true
}

// inventoryHash identifies a sorted inventory, with the image state when
// there is one (inUse sorted; retained in any order) and the companions
// when reported (sorted).
func inventoryHash(repos, images []string, stateOn bool, inUse []model.ImageRef, retained map[string]int64, compOn bool, companions []model.ImageRef, appRepos []string) string {
	h := sha256.New()
	for _, s := range repos {
		h.Write([]byte(s))
		h.Write([]byte{0})
	}
	h.Write([]byte{1})
	for _, s := range images {
		h.Write([]byte(s))
		h.Write([]byte{0})
	}
	if stateOn {
		// Absent without image state, so a worker with retention off
		// hashes exactly as before.
		h.Write([]byte{2})
		for _, r := range inUse {
			h.Write([]byte(r.Digest))
			h.Write([]byte{0})
			h.Write([]byte(r.Name))
			h.Write([]byte{0})
		}
		h.Write([]byte{3})
		keys := make([]string, 0, len(retained))
		for d := range retained {
			keys = append(keys, d)
		}
		sort.Strings(keys)
		var buf [20]byte
		for _, d := range keys {
			h.Write([]byte(d))
			h.Write([]byte{0})
			h.Write(strconv.AppendInt(buf[:0], retained[d], 10))
			h.Write([]byte{0})
		}
	}
	if compOn {
		// Absent with companions off: such a worker hashes as before.
		h.Write([]byte{4})
		var buf [20]byte
		for _, r := range companions {
			h.Write([]byte(r.Digest))
			h.Write([]byte{0})
			h.Write([]byte(r.Name))
			h.Write([]byte{0})
			h.Write(strconv.AppendInt(buf[:0], r.Size, 10))
			h.Write([]byte{0})
		}
		h.Write([]byte{5})
		for _, r := range appRepos {
			h.Write([]byte(r))
			h.Write([]byte{0})
		}
	}
	return hex.EncodeToString(h.Sum(nil)[:16])
}
