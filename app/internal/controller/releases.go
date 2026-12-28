package controller

import (
	"context"
	"errors"
	"net/http"
	"sort"
	"sync"
	"time"

	"angryduck/internal/imageref"
	"angryduck/internal/kube"
	"angryduck/internal/logging"
	"angryduck/internal/metrics"
	"angryduck/internal/model"
)

// Release results and whether the image was there in time.
const (
	releaseReleased   = "released"
	releaseUnfinished = "unfinished"

	imageReadyYes     = "yes"
	imageReadyNo      = "no"
	imageReadyUnknown = "unknown"
)

// releaseBuckets are in seconds. A rollout takes from seconds to minutes;
// a deploy may wait hours for a person.
var releaseBuckets = []float64{5, 10, 20, 30, 60, 90, 120, 180, 300, 600, 1200, 1800, 3600, 14400, 86400}

var releaseStages = []string{"total", "before_deploy", "image_wait", "rollout"}

// ReleasesConfig holds the release tracker's tunables.
type ReleasesConfig struct {
	Window     time.Duration // RELEASE_WINDOW_S: how long a push waits for its rollout, and a rollout for its end
	MaxWatches int           // RELEASE_MAX_WATCHES: rollouts followed side by side
}

// versionWatch follows the pods of one version (kube.NewVersionWatch).
type versionWatch interface {
	Run(ctx context.Context)
	Pods() (pods []kube.Pod, ok bool)
}

// ReleasesAPI is what the tracker asks Kubernetes.
type ReleasesAPI struct {
	// Watch follows the pods of one namespace with one version label, and
	// calls changed after every change.
	Watch func(namespace, labelSelector string, changed func()) versionWatch
	// Wanted is kube.Client.WantedPods.
	Wanted func(ctx context.Context, kind, namespace, name string) (n int, ok bool, err error)
}

// KubeReleasesAPI is the real one. resync and fallback are as in
// kube.NewPodWatch.
func KubeReleasesAPI(c *kube.Client, resync, fallback time.Duration) ReleasesAPI {
	return ReleasesAPI{
		Watch: func(namespace, labelSelector string, changed func()) versionWatch {
			return kube.NewVersionWatch(c, namespace, labelSelector, resync, fallback, changed)
		},
		Wanted: c.WantedPods,
	}
}

// Releases measures releases: a component (Deployment, StatefulSet or
// DaemonSet) starting to run an image CI just pushed. It only measures;
// nothing Angry Duck decides depends on it.
//
// A push is remembered for Window. The first Pending pod with its image,
// created after it, starts a release of that pod's component. From then on
// the pods of exactly that version are watched, until all the component
// wants are Ready. A version with pods older than the push was already
// running (the same tag pushed again, then a scale-up): not a release.
//
// Once released, further pods of the component don't count for that push,
// so scaling, restarts and node moves are never releases. Everything is in
// memory: a restarted controller forgets, and counts nothing it didn't see
// from the start.
type Releases struct {
	registry *Registry
	api      ReleasesAPI
	cfg      ReleasesConfig
	ctx      context.Context
	slots    chan struct{}

	total    *metrics.CounterVec
	pods     *metrics.CounterVec
	seconds  *metrics.HistogramVec
	stage    *metrics.RecentGaugeVec
	finished *metrics.RecentGaugeVec

	mu       sync.Mutex
	pushes   map[string]*push // by image
	releases map[component]*release
}

type component struct{ namespace, kind, name string }

// push is one preheated image waiting for the rollouts that run it.
type push struct {
	image string
	at    time.Time
	done  map[component]bool // released, or a newer push took over
	// skip is the versions that aren't, or are no longer, its release.
	skip map[string]bool
}

type release struct {
	component
	version  string // label selector of its pods
	image    string // the latest pushed one; the clock starts at its push
	pushes   []*push
	pushedAt time.Time
	started  time.Time // first new pod created
	ready    time.Time // latest new pod turned Ready
	seen     map[string]*releasePod
	waiting  int // pods waiting for an image now
	since    time.Time
	waited   time.Duration // while at least one pod waited
	wake     chan struct{}
	cancel   context.CancelFunc
}

type releasePod struct {
	node       string
	imageReady string // "" until scheduled
	waiting    bool
}

// NewReleases builds the tracker; its metrics exist only once this is
// called. ctx ends every watch it opens.
func NewReleases(ctx context.Context, registry *Registry, api ReleasesAPI, cfg ReleasesConfig) *Releases {
	t := &Releases{
		registry: registry, api: api, cfg: cfg, ctx: ctx,
		slots:  make(chan struct{}, max(1, cfg.MaxWatches)),
		pushes: map[string]*push{}, releases: map[component]*release{},
		total: metrics.NewCounterVec(
			"angryduck_controller_releases_total",
			"Releases ended: the first rollout of a preheated image in a component (Deployment, StatefulSet, DaemonSet). result: released (all its new pods were Ready), unfinished (a newer rollout replaced it, it wasn't done RELEASE_WINDOW_S after it started, or the component was deleted). image_ready: yes (the image was on the node of every new pod when it was scheduled), no (at least one pod had to wait), unknown (some node had no reporting worker, or a pod was scheduled unseen, and no pod is known to have waited).",
			"result", "image_ready"),
		pods: metrics.NewCounterVec(
			"angryduck_controller_release_pods_total",
			"New pods of the releases in releases_total, by whether the image was on their node when they were scheduled: yes, no, unknown. Counted when the release ends.",
			"image_ready"),
		seconds: metrics.NewHistogramVec(
			"angryduck_controller_release_seconds",
			"How long releases took, finished ones only (result released), one observation per stage. total: from the preheat to the last new pod Ready. before_deploy: until the first new pod was created. rollout: from there to the end; total is the two together. image_wait: the part of the rollout during which at least one new pod was on a node that didn't have the image yet. image_ready as in releases_total.",
			releaseBuckets, "stage", "image_ready"),
		stage: metrics.NewRecentGaugeVec(
			"angryduck_controller_release_stage_seconds",
			"The stages of a component's finished release (see angryduck_controller_release_seconds).",
			"component_namespace", "component_kind", "component", "image", "stage"),
		finished: metrics.NewRecentGaugeVec(
			"angryduck_controller_release_finished_timestamp_seconds",
			"When a component's release ended, as Unix time: its last new pod turned Ready (released), or it was given up (unfinished). result and image_ready as in angryduck_controller_releases_total.",
			"component_namespace", "component_kind", "component", "image", "result", "image_ready"),
	}
	for _, ir := range []string{imageReadyYes, imageReadyNo, imageReadyUnknown} {
		t.total.Add(0, releaseReleased, ir)
		t.total.Add(0, releaseUnfinished, ir)
		t.pods.Add(0, ir)
		for _, s := range releaseStages {
			t.seconds.Init(s, ir)
		}
	}
	registry.OnInventory(t.inventory)
	return t
}

// Push remembers that CI preheated image (normalized) at the given time.
func (t *Releases) Push(image string, at time.Time) {
	p := &push{image: image, at: at, done: map[component]bool{}, skip: map[string]bool{}}
	t.mu.Lock()
	t.pushes[image] = p
	t.mu.Unlock()
	time.AfterFunc(t.cfg.Window, func() {
		t.mu.Lock()
		if t.pushes[image] == p { // not pushed again since
			delete(t.pushes, image)
		}
		t.mu.Unlock()
	})
}

// Pod takes one change of the Pending pods (kube.PodWatch.OnPod).
func (t *Releases) Pod(kind string, p *kube.Pod) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.pushes) == 0 && len(t.releases) == 0 {
		return
	}
	version, ok := p.Version()
	if !ok {
		return
	}
	c := component{namespace: p.Metadata.Namespace}
	c.kind, c.name = p.Component()
	r := t.releases[c]
	if r == nil || r.version != version {
		if kind == "DELETED" {
			return
		}
		pushes := t.pushesOfLocked(p, c, version)
		if len(pushes) == 0 {
			return
		}
		if r != nil {
			t.endLocked(r, releaseUnfinished, time.Now(), "a newer rollout replaced it")
		}
		r = t.startLocked(c, version, pushes, p.Metadata.CreationTimestamp)
	}
	t.observeLocked(r, kind, p)
}

// pushesOfLocked returns the pushes p could be the first rollout of, the
// latest first.
func (t *Releases) pushesOfLocked(p *kube.Pod, c component, version string) []*push {
	var out []*push
	for _, cs := range [][]kube.Container{p.Spec.InitContainers, p.Spec.Containers} {
		for _, ctr := range cs {
			pu := t.pushes[imageref.Normalize(ctr.Image)]
			if pu == nil || pu.done[c] || pu.skip[skipKey(c, version)] || createdBefore(p, pu.at) {
				continue
			}
			known := false
			for _, o := range out {
				known = known || o == pu
			}
			if !known {
				out = append(out, pu)
			}
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].at.After(out[j].at) })
	return out
}

func skipKey(c component, version string) string {
	return c.namespace + "/" + c.kind + "/" + c.name + "/" + version
}

// createdBefore compares in whole seconds, as the API server keeps times.
func createdBefore(p *kube.Pod, at time.Time) bool {
	return p.Metadata.CreationTimestamp.Before(at.Truncate(time.Second))
}

func (t *Releases) startLocked(c component, version string, pushes []*push, created time.Time) *release {
	ctx, cancel := context.WithCancel(t.ctx)
	r := &release{
		component: c, version: version, image: pushes[0].image, pushes: pushes, pushedAt: pushes[0].at,
		started: created, seen: map[string]*releasePod{}, wake: make(chan struct{}, 1), cancel: cancel,
	}
	// An older push of the same repo will never be this component's
	// release anymore: its late pods don't bring it back.
	for _, pu := range pushes {
		for _, o := range t.pushes {
			if o != pu && o.at.Before(pu.at) && imageref.Repo(o.image) == imageref.Repo(pu.image) {
				o.done[c] = true
			}
		}
	}
	t.releases[c] = r
	logging.Infof("angryduck-controller: release: %s %s/%s started rolling out image=%s, %s after its preheat", c.kind, c.namespace, c.name, r.image, r.started.Sub(r.pushedAt).Round(time.Second))
	go t.follow(ctx, r)
	return r
}

// observeLocked notes when a new pod is scheduled, and whether its image
// was there.
func (t *Releases) observeLocked(r *release, kind string, p *kube.Pod) {
	pod := r.seen[p.Metadata.Name]
	if pod == nil {
		pod = &releasePod{}
		r.seen[p.Metadata.Name] = pod
	}
	if created := p.Metadata.CreationTimestamp; created.Before(r.started) {
		r.started = created
	}
	if kind == "DELETED" { // it runs now, or is gone
		t.arrivedLocked(r, pod)
		if pod.imageReady == "" {
			pod.imageReady = imageReadyUnknown
		}
		return
	}
	if p.Spec.NodeName == "" || pod.imageReady != "" {
		return
	}
	pod.node = p.Spec.NodeName
	has, known := t.hasImages(r, pod.node)
	switch {
	case !known || kind == "LIST": // it may have waited before we looked
		pod.imageReady = imageReadyUnknown
	case has:
		pod.imageReady = imageReadyYes
	default:
		pod.imageReady = imageReadyNo
		pod.waiting = true
		if r.waiting++; r.waiting == 1 {
			r.since = time.Now()
		}
	}
}

func (t *Releases) arrivedLocked(r *release, pod *releasePod) {
	if !pod.waiting {
		return
	}
	pod.waiting = false
	if r.waiting--; r.waiting == 0 {
		r.waited += time.Since(r.since)
	}
}

// hasImages reports whether node holds every pushed image of r; known is
// false when no worker reports for it.
func (t *Releases) hasImages(r *release, node string) (has, known bool) {
	images := make([]string, len(r.pushes))
	for i, pu := range r.pushes {
		images[i] = pu.image
	}
	return t.registry.NodeHasImages(node, images)
}

// inventory runs after node reported other images than before.
func (t *Releases) inventory(node string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, r := range t.releases {
		if r.waiting == 0 {
			continue
		}
		for _, pod := range r.seen {
			if pod.waiting && pod.node == node {
				if has, _ := t.hasImages(r, node); has {
					t.arrivedLocked(r, pod)
				}
			}
		}
	}
}

const (
	wantedBackoffMin = time.Second
	wantedBackoffMax = time.Minute
	wantedTimeout    = 5 * time.Second
)

// follow watches one release's pods until it ends. The pods carry their
// own times, so a watch that had to queue for a slot loses nothing.
func (t *Releases) follow(ctx context.Context, r *release) {
	deadline := time.NewTimer(t.cfg.Window)
	defer deadline.Stop()
	overdue := func() { t.end(r, releaseUnfinished, "it ran out of time") }
	select {
	case t.slots <- struct{}{}:
		defer func() { <-t.slots }()
	case <-ctx.Done():
		return
	case <-deadline.C:
		overdue()
		return
	}
	w := t.api.Watch(r.namespace, r.version, func() {
		select {
		case r.wake <- struct{}{}:
		default:
		}
	})
	go w.Run(ctx)
	backoff := wantedBackoffMin
	var retry <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-deadline.C:
			overdue()
			return
		case <-r.wake:
		case <-retry:
		}
		retry = nil
		pods, ok := w.Pods()
		if !ok {
			continue
		}
		ready, all, old := t.look(r, pods)
		if old {
			t.drop(r, "its version was running before the preheat")
			return
		}
		if !all {
			continue
		}
		wctx, cancel := context.WithTimeout(ctx, wantedTimeout)
		want, ok, err := t.api.Wanted(wctx, r.kind, r.namespace, r.name)
		cancel()
		var se *kube.StatusError
		switch {
		case ctx.Err() != nil:
			return
		case errors.As(err, &se) && se.Code == http.StatusForbidden:
			logging.Warnf("angryduck-controller: release: not allowed to read a %s, so releases can't be measured (add \"get\" on deployments, statefulsets and daemonsets to the controller's ClusterRole): %v", r.kind, err)
			t.drop(r, "its replica count can't be read")
			return
		case err != nil:
			logging.Warnf("angryduck-controller: release: reading %s %s/%s failed, trying again in %s: %v", r.kind, r.namespace, r.name, backoff, err)
			retry = time.After(backoff)
			backoff = min(backoff*2, wantedBackoffMax)
		case !ok:
			t.end(r, releaseUnfinished, "it was deleted")
			return
		case ready >= want:
			t.end(r, releaseReleased, "")
			return
		}
	}
}

// look reads the version's pods: how many are Ready, whether all are, and
// whether one is older than the push.
func (t *Releases) look(r *release, pods []kube.Pod) (ready int, all, old bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	live := 0
	for i := range pods {
		p := &pods[i]
		if createdBefore(p, r.pushedAt) {
			return 0, false, true
		}
		if p.Metadata.CreationTimestamp.Before(r.started) {
			r.started = p.Metadata.CreationTimestamp
		}
		if pod := r.seen[p.Metadata.Name]; pod != nil && p.Status.Phase != "Pending" {
			t.arrivedLocked(r, pod) // in case the Pending watch missed it
		}
		if p.Metadata.DeletionTimestamp != nil {
			continue
		}
		live++
		if since, ok := p.Ready(); ok {
			ready++
			if since.After(r.ready) {
				r.ready = since
			}
		}
	}
	return ready, live > 0 && ready == live, false
}

// drop forgets a release that isn't one, or can't be measured.
func (t *Releases) drop(r *release, why string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.releases[r.component] != r {
		return
	}
	t.closeLocked(r)
	logging.Infof("angryduck-controller: release: not counting %s %s/%s image=%s: %s", r.kind, r.namespace, r.name, r.image, why)
}

func (t *Releases) closeLocked(r *release) {
	r.cancel()
	delete(t.releases, r.component)
	for _, pu := range r.pushes {
		pu.skip[skipKey(r.component, r.version)] = true
	}
}

func (t *Releases) end(r *release, result, why string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.releases[r.component] != r {
		return // replaced meanwhile
	}
	t.endLocked(r, result, time.Now(), why)
}

func (t *Releases) endLocked(r *release, result string, now time.Time, why string) {
	t.closeLocked(r)
	if r.waiting > 0 {
		r.waited += now.Sub(r.since)
		r.waiting = 0
	}
	counts := map[string]int64{}
	for _, pod := range r.seen {
		if pod.imageReady == "" {
			if pod.node == "" && result == releaseUnfinished {
				continue // never scheduled
			}
			pod.imageReady = imageReadyUnknown
		}
		counts[pod.imageReady]++
	}
	imageReady := imageReadyUnknown
	switch {
	case counts[imageReadyNo] > 0:
		imageReady = imageReadyNo
	case counts[imageReadyYes] > 0 && counts[imageReadyUnknown] == 0:
		imageReady = imageReadyYes
	}
	t.total.Inc(result, imageReady)
	for ir, n := range counts {
		t.pods.Add(n, ir)
	}
	labels := []string{r.namespace, r.kind, r.name, r.image}
	if result != releaseReleased {
		t.finished.Set(float64(now.Unix()), append(labels, result, imageReady)...)
		logging.Infof("angryduck-controller: release: %s %s/%s image=%s unfinished: %s", r.kind, r.namespace, r.name, r.image, why)
		return
	}
	for _, pu := range r.pushes {
		pu.done[r.component] = true
	}
	// Kubernetes keeps whole seconds, the push is to the nanosecond: a
	// stage can't be less than nothing.
	before := max(0, r.started.Sub(r.pushedAt))
	rollout := max(0, r.ready.Sub(r.started))
	took := map[string]time.Duration{"total": before + rollout, "before_deploy": before, "rollout": rollout, "image_wait": min(r.waited, rollout)}
	for _, s := range releaseStages {
		t.seconds.Observe(took[s].Seconds(), s, imageReady)
		t.stage.Set(took[s].Seconds(), append(labels[:4:4], s)...)
	}
	t.finished.Set(float64(r.ready.Unix()), append(labels[:4:4], result, imageReady)...)
	logging.Infof("angryduck-controller: release: %s %s/%s runs image=%s, %s after its preheat: %s before the deploy, %s rolling out, %s of it waiting for the image (image_ready=%s, %d pod(s))",
		r.kind, r.namespace, r.name, r.image, took["total"].Round(time.Second), before.Round(time.Second), rollout.Round(time.Second), took["image_wait"].Round(time.Millisecond), imageReady, len(r.seen))
}

// Status returns the releases going on, for /status.
func (t *Releases) Status() []model.ReleaseStatus {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]model.ReleaseStatus, 0, len(t.releases))
	for _, r := range t.releases {
		out = append(out, model.ReleaseStatus{
			Namespace: r.namespace, Kind: r.kind, Name: r.name, Image: r.image,
			PushedAt: r.pushedAt, StartedAt: r.started, Pods: len(r.seen), PodsWaiting: r.waiting,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		return a.Namespace+"/"+a.Kind+"/"+a.Name < b.Namespace+"/"+b.Kind+"/"+b.Name
	})
	return out
}
