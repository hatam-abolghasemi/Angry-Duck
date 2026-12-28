package controller

import (
	"sort"
	"sync"
	"time"

	"angryduck/internal/layerindex"
	"angryduck/internal/logging"
	"angryduck/internal/metrics"
	"angryduck/internal/model"
)

var layerIndexDigests = metrics.NewGaugeVec(
	"angryduck_controller_layer_index_digests",
	"Distinct blob digests and snapshot chainIDs held in the controller's layer index, across all nodes.",
)

// workerEntry is the controller's internal record of a single worker.
type workerEntry struct {
	NodeID      string
	Address     string
	Utilization float64
	// Repos is the sorted set of bare repo identities (imageref.Repo)
	// this node last reported having locally, any tag. Images is every
	// full image reference it reported (tag and repo@digest forms), also
	// sorted; the rescuer uses it to find nodes holding the exact image a
	// stuck pod needs. Both hold interned strings shared across nodes,
	// since most nodes run the same images, and are replaced, never
	// modified, so a copy taken by FreshWorkers stays valid.
	Repos    []string
	Images   []string
	invHash  string // InventoryHash of the inventory held
	LastSeen time.Time
	// Streams: the worker serves spread blobs it is still receiving.
	Streams bool
	// ContainerdDown: the worker can't reach containerd. It neither serves
	// nor receives anything until a report says otherwise (see isFresh).
	ContainerdDown bool
	// Image state for retention, when the worker reports it (ImageState):
	// the images its containers use (sorted by digest, strings interned)
	// and the retention copies it keeps. Replaced, never modified.
	ImageState bool
	InUse      []model.ImageRef
	Retained   map[string]int64
	// Companion images it runs beside app images, when it reports them
	// (CompanionState). Replaced, never modified.
	CompanionState bool
	Companions     []model.ImageRef
	AppRepos       []string // the app repos of the set it holds, sorted
}

// hasSorted reports whether sorted list contains s.
func hasSorted(list []string, s string) bool {
	i := sort.SearchStrings(list, s)
	return i < len(list) && list[i] == s
}

// HasRepo reports whether this worker last reported having repo present
// locally under any tag.
func (w *workerEntry) HasRepo(repo string) bool {
	if repo == "" {
		return false
	}
	return hasSorted(w.Repos, repo)
}

// HasImage reports whether this worker last reported having exactly image
// (a normalized reference) locally.
func (w *workerEntry) HasImage(image string) bool {
	if image == "" {
		return false
	}
	return hasSorted(w.Images, image)
}

// Registry tracks all workers the controller has heard from, and the
// currently active "preheat" target image (if any).
type Registry struct {
	mu          sync.RWMutex
	workers     map[string]*workerEntry
	staleAfter  time.Duration
	targetImage string
	targetSetAt time.Time
	targetTTL   time.Duration
	// layers is which image layers each node holds. It has its own lock
	// and lives outside workerEntry, which FreshWorkers copies.
	layers *layerindex.Index
	// names interns repo and image strings across workers. Guarded by mu.
	names interner
	// onNewNode runs, under mu, for every node the first time it reports.
	onNewNode []func(node string)
	// companionAck fills a report ack's companion set (see
	// SetCompanionAck); nil: none sent.
	companionAck func(held string) *model.CompanionSet
	// onImageState runs, outside mu, after a report changed a node's
	// image state.
	onImageState []func()
	// onInventory runs, outside mu, after a report changed which images a
	// node holds.
	onInventory []func(node string)
}

// OnImageState registers fn to run after any report that changed a
// node's in-use images, retention copies or companion images. fn must not
// block.
func (r *Registry) OnImageState(fn func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.onImageState = append(r.onImageState, fn)
}

// OnInventory registers fn to run after any report that changed which
// images a node holds. fn must not block.
func (r *Registry) OnInventory(fn func(node string)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.onInventory = append(r.onInventory, fn)
}

// NodeHasImages reports whether node holds all of images (normalized
// references); known is false when no fresh worker reports for it.
func (r *Registry) NodeHasImages(node string, images []string) (has, known bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	w := r.workers[node]
	if w == nil || !r.isFresh(w, time.Now()) {
		return false, false
	}
	for _, img := range images {
		if !w.HasImage(img) {
			return false, true
		}
	}
	return true, true
}

// SetCompanionAck makes every report ack carry what fn returns for the
// companion set hash the worker holds. fn must not block or call back into
// the registry.
func (r *Registry) SetCompanionAck(fn func(held string) *model.CompanionSet) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.companionAck = fn
}

// interner keeps one copy of each string held by any worker's inventory,
// with a count of the lists holding it.
type interner struct{ m map[string]internEntry }

type internEntry struct {
	s string // the canonical copy
	n int32
}

// intern returns the canonical copy of s and takes a reference.
func (in *interner) intern(s string) string {
	if in.m == nil {
		in.m = make(map[string]internEntry)
	}
	e, ok := in.m[s]
	if !ok {
		e.s = s
	}
	e.n++
	in.m[s] = e
	return e.s
}

// release drops one reference to s.
func (in *interner) release(s string) {
	e, ok := in.m[s]
	if !ok {
		return
	}
	if e.n--; e.n <= 0 {
		delete(in.m, s)
		return
	}
	in.m[s] = e
}

// internList returns list sorted, deduplicated, without empty entries and
// interned. If that equals old, old itself is returned and no references
// change; otherwise the new list's references are taken and old's dropped.
func (in *interner) internList(old, list []string) []string {
	clean := make([]string, 0, len(list))
	for _, s := range list {
		if s != "" {
			clean = append(clean, s)
		}
	}
	sort.Strings(clean)
	uniq := clean[:0]
	for i, s := range clean {
		if i == 0 || s != clean[i-1] {
			uniq = append(uniq, s)
		}
	}
	if equalStrings(uniq, old) {
		return old
	}
	out := make([]string, len(uniq)) // exact size: this is what's kept
	for i, s := range uniq {
		out[i] = in.intern(s)
	}
	for _, s := range old {
		in.release(s)
	}
	return out
}

// internRefs is internList for image refs: refs sorted by digest, with
// both strings interned. old is returned, and no references change, when
// refs equals it.
func (in *interner) internRefs(old, refs []model.ImageRef) []model.ImageRef {
	if len(refs) == len(old) {
		same := true
		for i := range refs {
			if refs[i] != old[i] {
				same = false
				break
			}
		}
		if same {
			return old
		}
	}
	var out []model.ImageRef
	if len(refs) > 0 {
		out = make([]model.ImageRef, len(refs))
		for i, ref := range refs {
			out[i] = model.ImageRef{Digest: in.intern(ref.Digest), Name: in.intern(ref.Name), Size: ref.Size}
		}
		sort.Slice(out, func(i, j int) bool { return out[i].Digest < out[j].Digest })
	}
	for _, ref := range old {
		in.release(ref.Digest)
		in.release(ref.Name)
	}
	return out
}

func equalRetained(a, b map[string]int64) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if bv, ok := b[k]; !ok || bv != v {
			return false
		}
	}
	return true
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// NewRegistry builds an empty worker registry.
func NewRegistry(staleAfter, targetTTL time.Duration) *Registry {
	return &Registry{
		workers:    make(map[string]*workerEntry),
		staleAfter: staleAfter,
		targetTTL:  targetTTL,
		layers:     layerindex.New(),
	}
}

// OnNewNode registers fn to run the first time each node reports, so
// per-node metrics start at zero instead of appearing with their first
// event. fn must not call back into the Registry.
func (r *Registry) OnNewNode(fn func(node string)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.onNewNode = append(r.onNewNode, fn)
}

// ImageHolders returns, for every image reference a fresh worker holds,
// how many fresh workers hold it.
func (r *Registry) ImageHolders() map[string]int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	now := time.Now()
	out := make(map[string]int)
	for _, w := range r.workers {
		if r.isFresh(w, now) {
			for _, img := range w.Images {
				out[img]++
			}
		}
	}
	return out
}

// ImageHolderList returns every fresh worker that holds exactly image.
func (r *Registry) ImageHolderList(image string) []model.Holder {
	r.mu.RLock()
	defer r.mu.RUnlock()
	now := time.Now()
	var out []model.Holder
	for _, w := range r.workers {
		if r.isFresh(w, now) && w.HasImage(image) {
			out = append(out, model.Holder{NodeID: w.NodeID, Address: w.Address})
		}
	}
	return out
}

// Layers returns the layer index.
func (r *Registry) Layers() *layerindex.Index { return r.layers }

// Update records (or refreshes) a worker's latest report and returns the
// ack to send back, which tells the worker where its layer sync stands.
func (r *Registry) Update(rep model.WorkerReport) model.ReportAck {
	ack := model.ReportAck{Accepted: true}
	if rep.Layers != nil {
		ack.LayersSeq, ack.LayersResync = r.layers.Apply(rep.NodeID, rep.Layers)
		layerIndexDigests.Set(float64(r.layers.Unique()))
	} else if _, _, known := r.layers.Counts(rep.NodeID); known {
		// Unchanged since the last sync: confirm what we hold, so the
		// worker can tell a controller that restarted (holds nothing,
		// resync) from one that simply had nothing new.
		ack.LayersSeq = r.layers.Seq(rep.NodeID)
	}
	r.mu.Lock()
	var stateChanged, imagesChanged bool
	defer func() {
		fns, invFns := r.onImageState, r.onInventory
		r.mu.Unlock()
		if stateChanged {
			for _, fn := range fns {
				fn()
			}
		}
		if imagesChanged {
			for _, fn := range invFns {
				fn(rep.NodeID)
			}
		}
	}()
	if r.companionAck != nil {
		ack.Companions = r.companionAck(rep.CompanionsHash)
	}
	w, ok := r.workers[rep.NodeID]
	if !ok {
		w = &workerEntry{NodeID: rep.NodeID}
		r.workers[rep.NodeID] = w
		for _, fn := range r.onNewNode {
			fn(rep.NodeID)
		}
	}
	w.Address = rep.Address
	w.Utilization = rep.Utilization
	w.LastSeen = rep.Timestamp
	w.Streams = rep.Streams
	if rep.ContainerdDown != w.ContainerdDown {
		if rep.ContainerdDown {
			logging.Warnf("angryduck-controller: node=%s reports containerd unreachable: it gets no work and serves no one until it's back", rep.NodeID)
		} else {
			logging.Infof("angryduck-controller: node=%s reaches containerd again", rep.NodeID)
		}
	}
	w.ContainerdDown = rep.ContainerdDown

	// A worker omits an unchanged inventory once we've echoed its hash.
	// Workers that predate this never omit it.
	if rep.InventoryOmitted {
		if rep.InventoryHash == "" || rep.InventoryHash != w.invHash {
			// Not what we hold (we restarted, say): keep what we have
			// and don't echo, so the worker sends the full lists next.
			return ack
		}
	} else {
		w.Repos = r.names.internList(w.Repos, rep.Repos)
		images := r.names.internList(w.Images, rep.Images)
		imagesChanged = len(images) != len(w.Images) || (len(images) > 0 && &images[0] != &w.Images[0])
		w.Images = images
		w.invHash = rep.InventoryHash
		inUse := r.names.internRefs(w.InUse, rep.InUse)
		retained := rep.Retained
		if len(retained) == 0 {
			retained = nil
		}
		if rep.ImageState != w.ImageState || len(inUse) != len(w.InUse) || (len(inUse) > 0 && &inUse[0] != &w.InUse[0]) || !equalRetained(retained, w.Retained) {
			stateChanged = true
		}
		w.ImageState, w.InUse = rep.ImageState, inUse
		if !equalRetained(retained, w.Retained) {
			w.Retained = retained
		}
		comps := r.names.internRefs(w.Companions, rep.Companions)
		if rep.CompanionState != w.CompanionState || len(comps) != len(w.Companions) || (len(comps) > 0 && &comps[0] != &w.Companions[0]) {
			stateChanged = true
		}
		w.CompanionState, w.Companions = rep.CompanionState, comps
		appRepos := r.names.internList(w.AppRepos, rep.AppRepos)
		if len(appRepos) != len(w.AppRepos) || (len(appRepos) > 0 && &appRepos[0] != &w.AppRepos[0]) {
			stateChanged = true
		}
		w.AppRepos = appRepos
	}
	ack.InventoryHash = w.invHash
	return ack
}

// isFresh reports whether a worker has reported within staleAfter of now
// and can reach containerd: a node that can't neither holds nor receives
// anything usable. Caller must hold at least a read lock.
func (r *Registry) isFresh(w *workerEntry, now time.Time) bool {
	return now.Sub(w.LastSeen) <= r.staleAfter && !w.ContainerdDown
}

// FreshWorkers returns all workers that have reported recently, sorted by
// ascending utilization (least-full node first).
func (r *Registry) FreshWorkers() []*workerEntry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	now := time.Now()
	var fresh []*workerEntry
	for _, w := range r.workers {
		if r.isFresh(w, now) {
			// copy to avoid races after unlocking
			cp := *w
			fresh = append(fresh, &cp)
		}
	}
	sort.Slice(fresh, func(i, j int) bool {
		return fresh[i].Utilization < fresh[j].Utilization
	})
	return fresh
}

// FreshCount is a cheap check used by the webhook handler to decide whether
// to accept a preheat request at all ("no guessing at disk state").
func (r *Registry) FreshCount() int {
	return len(r.FreshWorkers())
}

// SetTarget records the image the pipeline just pushed, which the ranker
// loop will keep ordering fresh workers to pull until it expires (targetTTL)
// or a newer target replaces it.
func (r *Registry) SetTarget(image string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.targetImage = image
	r.targetSetAt = time.Now()
}

// CurrentTarget returns the active target image and whether it's still
// within its TTL window. An empty image means "nothing to preheat".
func (r *Registry) CurrentTarget() (image string, setAt time.Time, active bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.targetImage == "" {
		return "", time.Time{}, false
	}
	if time.Since(r.targetSetAt) > r.targetTTL {
		return r.targetImage, r.targetSetAt, false
	}
	return r.targetImage, r.targetSetAt, true
}

// Snapshot builds the full debug view served at /status.
func (r *Registry) Snapshot() model.ControllerStatus {
	r.mu.RLock()
	now := time.Now()
	var out []model.WorkerStatus
	for _, w := range r.workers {
		var repos []string
		if len(w.Repos) > 0 {
			repos = append([]string(nil), w.Repos...) // already sorted
		}
		blobs, snaps, known := r.layers.Counts(w.NodeID)
		out = append(out, model.WorkerStatus{
			NodeID:         w.NodeID,
			Address:        w.Address,
			Utilization:    w.Utilization,
			Repos:          repos,
			LastSeen:       w.LastSeen,
			Fresh:          r.isFresh(w, now),
			ContainerdDown: w.ContainerdDown,
			LayersKnown:    known,
			Blobs:          blobs,
			Snapshots:      snaps,
		})
	}
	target := r.targetImage
	setAt := r.targetSetAt
	r.mu.RUnlock()

	sort.Slice(out, func(i, j int) bool { return out[i].NodeID < out[j].NodeID })

	freshCount := 0
	for _, w := range out {
		if w.Fresh {
			freshCount++
		}
	}

	status := model.ControllerStatus{
		Workers:     out,
		FreshCount:  freshCount,
		TargetImage: target,
	}
	if target != "" {
		t := setAt
		status.TargetSetAt = &t
	}
	return status
}

// Holders returns every fresh worker (least full first) whose layer
// inventory holds blob digest, then those in also that it doesn't list
// yet, then those in arriving (still receiving it, marked Arriving) whose
// worker streams, leaving out exclude.
func (r *Registry) Holders(digest, exclude string, also, arriving []string) []model.Holder {
	fresh := r.FreshWorkers()
	ids := make([]string, 0, len(fresh))
	addr := make(map[string]string, len(fresh))
	var streams map[string]bool
	if len(arriving) > 0 {
		streams = make(map[string]bool, len(arriving))
	}
	for _, w := range fresh {
		if w.NodeID != exclude {
			ids = append(ids, w.NodeID)
			addr[w.NodeID] = w.Address
			if streams != nil && w.Streams {
				streams[w.NodeID] = true
			}
		}
	}
	var out []model.Holder
	seen := map[string]bool{}
	for _, n := range r.layers.Holders(digest, ids) {
		out = append(out, model.Holder{NodeID: n, Address: addr[n]})
		seen[n] = true
	}
	// Nodes known to hold it ahead of their next inventory (a blob that
	// just landed in a spread), if they are fresh and not excluded.
	for _, n := range also {
		if a, ok := addr[n]; ok && !seen[n] {
			out = append(out, model.Holder{NodeID: n, Address: a})
			seen[n] = true
		}
	}
	// Last, nodes still receiving it: a stream waits on their transfer.
	for _, n := range arriving {
		if a, ok := addr[n]; ok && !seen[n] && streams[n] {
			out = append(out, model.Holder{NodeID: n, Address: a, Arriving: true})
			seen[n] = true
		}
	}
	return out
}

// worker returns a copy of node's entry, or nil.
func (r *Registry) worker(node string) *workerEntry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	w := r.workers[node]
	if w == nil {
		return nil
	}
	cp := *w
	return &cp
}
