package controller

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"angryduck/internal/kube"
	"angryduck/internal/model"
)

const (
	relV1 = "r.example.com/shop/app:v1"
	relV2 = "r.example.com/shop/app:v2"
)

// relWatch is one version's watch, driven by the test.
type relWatch struct {
	mu      sync.Mutex
	pods    []kube.Pod
	synced  bool
	changed func()
	ctx     context.Context
}

func (w *relWatch) Run(ctx context.Context) {
	w.mu.Lock()
	w.ctx = ctx
	w.mu.Unlock()
	w.changed()
	<-ctx.Done()
}

func (w *relWatch) Pods() ([]kube.Pod, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]kube.Pod(nil), w.pods...), w.synced
}

func (w *relWatch) set(pods ...kube.Pod) {
	w.mu.Lock()
	w.pods, w.synced = pods, true
	w.mu.Unlock()
	w.changed()
}

type relFixture struct {
	*Releases
	t   *testing.T
	reg *Registry

	mu      sync.Mutex
	watches map[string]*relWatch // by namespace/selector
	want    int
	gone    bool
	err     error
	asked   int
}

func newRelFixture(t *testing.T, cfg ReleasesConfig) *relFixture {
	t.Helper()
	f := &relFixture{t: t, reg: NewRegistry(time.Minute, time.Minute), watches: map[string]*relWatch{}, want: 1}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if cfg.Window == 0 {
		cfg.Window = time.Hour
	}
	if cfg.MaxWatches == 0 {
		cfg.MaxWatches = 10
	}
	f.Releases = NewReleases(ctx, f.reg, ReleasesAPI{
		Watch: func(ns, sel string, changed func()) versionWatch {
			f.mu.Lock()
			defer f.mu.Unlock()
			w := &relWatch{changed: changed}
			f.watches[ns+"/"+sel] = w
			return w
		},
		Wanted: func(context.Context, string, string, string) (int, bool, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.asked++
			return f.want, !f.gone, f.err
		},
	}, cfg)
	return f
}

func (f *relFixture) report(node string, images ...string) {
	f.reg.Update(model.WorkerReport{NodeID: node, Address: node + ":1", Timestamp: time.Now(), Images: images})
}

func (f *relFixture) watch(hash string) *relWatch {
	f.t.Helper()
	key := "shop/pod-template-hash=" + hash
	f.eventually("watch of "+hash, func() bool { return f.watches[key] != nil })
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.watches[key]
}

func (f *relFixture) eventually(what string, cond func() bool) {
	f.t.Helper()
	for end := time.Now().Add(3 * time.Second); ; time.Sleep(2 * time.Millisecond) {
		f.mu.Lock()
		ok := cond()
		f.mu.Unlock()
		if ok {
			return
		}
		if time.Now().After(end) {
			f.t.Fatalf("timed out: %s", what)
		}
	}
}

func (f *relFixture) ended() {
	f.t.Helper()
	f.eventually("release ends", func() bool { return len(f.Status()) == 0 })
}

func (f *relFixture) expect(lines ...string) {
	f.t.Helper()
	out := scrape(f.t)
	for _, l := range lines {
		if !strings.Contains(out, "angryduck_controller_release"+l+"\n") {
			f.t.Errorf("missing %s in:\n%s", l, grepLines(out, "angryduck_controller_release"))
		}
	}
}

func grepLines(s, sub string) string {
	var b strings.Builder
	for _, l := range strings.Split(s, "\n") {
		if strings.HasPrefix(l, sub) && !strings.Contains(l, "_bucket") && !strings.HasSuffix(l, " 0") {
			b.WriteString(l + "\n")
		}
	}
	return b.String()
}

func relPod(name, hash, image, node string, created time.Time) kube.Pod {
	var p kube.Pod
	p.Metadata.Namespace, p.Metadata.Name = "shop", name
	p.Metadata.CreationTimestamp = created.Truncate(time.Second)
	p.Metadata.Labels.TemplateHash = hash
	p.Metadata.OwnerReferences = []kube.OwnerReference{{Kind: "ReplicaSet", Name: "app-" + hash, Controller: true}}
	p.Spec.NodeName = node
	p.Spec.Containers = []kube.Container{{Name: "sidecar", Image: "nginx"}, {Name: "app", Image: image}}
	p.Status.Phase = "Pending"
	return p
}

func relReady(p kube.Pod, at time.Time) kube.Pod {
	p.Status.Phase = "Running"
	p.Status.Conditions = []kube.PodCondition{{Type: "Ready", Status: "True", LastTransitionTime: at.Truncate(time.Second)}}
	return p
}

func TestReleaseImageReady(t *testing.T) {
	f := newRelFixture(t, ReleasesConfig{})
	f.want = 2
	pushed := time.Now().Add(-100 * time.Second).Truncate(time.Second)
	f.report("w1", relV2)
	f.report("w2", relV2)
	f.Push(relV2, pushed)
	a := relPod("a", "h2", relV2, "", pushed.Add(60*time.Second))
	f.Pod("ADDED", &a)
	a.Spec.NodeName = "w1"
	f.Pod("MODIFIED", &a)
	w := f.watch("h2")
	aReady := relReady(a, pushed.Add(70*time.Second))
	f.Pod("DELETED", &aReady)
	w.set(aReady)
	f.eventually("asks how many are wanted", func() bool { return f.asked > 0 })
	if len(f.Status()) != 1 {
		t.Fatal("ended after the first wave: 1 of 2 pods")
	}
	b := relPod("b", "h2", relV2, "w2", pushed.Add(72*time.Second))
	f.Pod("ADDED", &b)
	w.set(aReady, b)
	w.set(aReady, relReady(b, pushed.Add(85*time.Second)))
	f.ended()
	const l = `component_namespace="shop",component_kind="Deployment",component="app",image="` + relV2 + `",`
	f.expect(
		`s_total{result="released",image_ready="yes"} 1`,
		`_pods_total{image_ready="yes"} 2`,
		`_stage_seconds{`+l+`stage="total"} 85`,
		`_stage_seconds{`+l+`stage="before_deploy"} 60`,
		`_stage_seconds{`+l+`stage="rollout"} 25`,
		`_stage_seconds{`+l+`stage="image_wait"} 0`,
		`_seconds_sum{stage="total",image_ready="yes"} 85`,
		`_seconds_count{stage="image_wait",image_ready="yes"} 1`,
	)
	w.mu.Lock()
	ctx := w.ctx
	w.mu.Unlock()
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Error("the watch stays open after the release")
	}

	// Scaling up, or a config-only rollout, isn't another release.
	c := relPod("c", "h2", relV2, "w1", time.Now())
	f.Pod("ADDED", &c)
	d := relPod("d", "h3", relV2, "w1", time.Now())
	f.Pod("ADDED", &d)
	if s := f.Status(); len(s) != 0 {
		t.Errorf("counted again: %+v", s)
	}
}

func TestReleaseWaitsForImage(t *testing.T) {
	f := newRelFixture(t, ReleasesConfig{})
	f.want = 2
	pushed := time.Now().Add(-30 * time.Second)
	f.report("w1", relV1)
	f.report("w2", relV1, relV2)
	f.Push(relV2, pushed)
	a := relPod("a", "h2", relV2, "w1", time.Now())
	b := relPod("b", "h2", relV2, "w2", time.Now())
	f.Pod("ADDED", &a)
	f.Pod("ADDED", &b)
	if s := f.Status(); len(s) != 1 || s[0].PodsWaiting != 1 || s[0].Pods != 2 {
		t.Fatalf("status %+v", s)
	}
	f.report("w2", relV2) // another node: a still waits
	time.Sleep(40 * time.Millisecond)
	f.report("w1", relV1, relV2)
	if s := f.Status(); s[0].PodsWaiting != 0 {
		t.Fatalf("still waiting: %+v", s)
	}
	f.mu.Lock()
	r := f.releases[component{"shop", "Deployment", "app"}]
	f.mu.Unlock()
	if r.waited < 40*time.Millisecond || r.waited > time.Second {
		t.Errorf("waited %s", r.waited)
	}
	f.watch("h2").set(relReady(a, time.Now().Add(5*time.Second)), relReady(b, time.Now().Add(9*time.Second)))
	f.ended()
	f.expect(`s_total{result="released",image_ready="no"} 1`, `_pods_total{image_ready="no"} 1`)
}

func TestReleaseNotCounted(t *testing.T) {
	pushed := time.Now().Add(-10 * time.Second)
	t.Run("same tag scaled up", func(t *testing.T) {
		f := newRelFixture(t, ReleasesConfig{})
		f.Push(relV2, pushed)
		p := relPod("new", "h2", relV2, "w1", time.Now())
		f.Pod("ADDED", &p)
		f.watch("h2").set(p, relReady(relPod("old", "h2", relV2, "w1", pushed.Add(-time.Hour)), pushed))
		f.ended()
		f.Pod("MODIFIED", &p)
		if len(f.Status()) != 0 {
			t.Error("came back")
		}
		q := relPod("q", "h9", relV2, "w1", time.Now()) // the real rollout
		f.Pod("ADDED", &q)
		if len(f.Status()) != 1 {
			t.Error("the real rollout isn't seen")
		}
	})
	t.Run("no permission", func(t *testing.T) {
		f := newRelFixture(t, ReleasesConfig{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "no", http.StatusForbidden) }))
		defer srv.Close()
		_, _, f.err = kube.New(srv.URL, "", srv.Client()).WantedPods(context.Background(), "Deployment", "shop", "app")
		f.Push(relV2, pushed)
		p := relPod("a", "h2", relV2, "w1", time.Now())
		f.Pod("ADDED", &p)
		f.watch("h2").set(relReady(p, time.Now()))
		f.ended()
	})
	t.Run("others", func(t *testing.T) {
		f := newRelFixture(t, ReleasesConfig{})
		f.Push(relV2, pushed)
		old := relPod("a", "h2", relV2, "w1", pushed.Add(-time.Minute))
		other := relPod("b", "h2", relV1, "w1", time.Now())
		job := relPod("c", "h2", relV2, "w1", time.Now())
		job.Metadata.OwnerReferences[0] = kube.OwnerReference{Kind: "Job", Name: "j", Controller: true}
		for _, p := range []kube.Pod{old, other, job} {
			f.Pod("ADDED", &p)
		}
		if s := f.Status(); len(s) != 0 {
			t.Errorf("%+v", s)
		}
	})
	if out := scrape(t); !strings.Contains(out, `angryduck_controller_releases_total{result="unfinished",image_ready="unknown"} 0`) ||
		!strings.Contains(out, `angryduck_controller_releases_total{result="released",image_ready="unknown"} 0`) {
		t.Errorf("something was counted:\n%s", grepLines(out, "angryduck_controller_release"))
	}
}

func TestReleaseUnfinished(t *testing.T) {
	t.Run("replaced", func(t *testing.T) {
		f := newRelFixture(t, ReleasesConfig{})
		f.report("w1", relV1, relV2)
		f.Push(relV1, time.Now().Add(-20*time.Second))
		p1 := relPod("a", "h1", relV1, "w1", time.Now())
		f.Pod("ADDED", &p1)
		f.Push(relV2, time.Now().Add(-5*time.Second))
		p2 := relPod("b", "h2", relV2, "w1", time.Now())
		f.Pod("ADDED", &p2)
		late := relPod("c", "h1", relV1, "w1", time.Now())
		f.Pod("ADDED", &late) // the old version's stragglers don't take it back
		if s := f.Status(); len(s) != 1 || s[0].Image != relV2 {
			t.Fatalf("%+v", s)
		}
		f.expect(`s_total{result="unfinished",image_ready="yes"} 1`)
		f.watch("h2").set(relReady(p2, time.Now()))
		f.ended()
		f.expect(`s_total{result="released",image_ready="yes"} 1`)
	})
	t.Run("out of time", func(t *testing.T) {
		f := newRelFixture(t, ReleasesConfig{Window: 100 * time.Millisecond})
		f.report("w1", relV2)
		f.Push(relV2, time.Now())
		p := relPod("a", "h2", relV2, "w1", time.Now())
		f.Pod("ADDED", &p)
		f.watch("h2").set(p)
		f.ended()
		f.expect(`s_total{result="unfinished",image_ready="yes"} 1`)
		f.eventually("push forgotten", func() bool {
			f.Releases.mu.Lock()
			defer f.Releases.mu.Unlock()
			return len(f.pushes) == 0
		})
	})
	t.Run("deleted", func(t *testing.T) {
		f := newRelFixture(t, ReleasesConfig{MaxWatches: 1})
		f.gone = true
		f.Push(relV2, time.Now())
		p := relPod("a", "h2", relV2, "w1", time.Now()) // no worker on w1
		f.Pod("ADDED", &p)
		f.watch("h2").set(relReady(p, time.Now()))
		f.ended()
		f.expect(`s_total{result="unfinished",image_ready="unknown"} 1`)
	})
}
