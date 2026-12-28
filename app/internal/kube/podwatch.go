package kube

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sync"
	"time"

	"angryduck/internal/logging"
)

// PodWatch keeps the pods matching a field selector, following a watch
// instead of listing them on a timer, and calls changed after every change.
// It lists once, then watches from that list's version; the watch resumes
// where it stopped, and a full list happens again only when the API server
// no longer has that version (410), after an error, or every resync as a
// safety net against a missed event.
//
// When the service account may list but not watch pods (an older RBAC
// rule), it lists every fallback instead, as before.
type PodWatch struct {
	c        *Client
	stream   *http.Client
	path     string
	selector string // as given; query is what is sent
	query    url.Values
	resync   time.Duration
	fallback time.Duration
	changed  func()
	onPod    func(kind string, p *Pod)

	mu     sync.Mutex
	pods   map[string]Pod
	synced bool
}

// NewPodWatch builds a watch of pods matching fieldSelector.
func NewPodWatch(c *Client, fieldSelector string, resync, fallback time.Duration, changed func()) *PodWatch {
	return newPodWatch(c, podsPath, fieldSelector, url.Values{"fieldSelector": {fieldSelector}}, resync, fallback, changed)
}

// NewVersionWatch builds a watch of only the pods of one namespace that
// carry one version label (see Pod.Version): the new pods of one rollout.
func NewVersionWatch(c *Client, namespace, labelSelector string, resync, fallback time.Duration, changed func()) *PodWatch {
	return newPodWatch(c, "/api/v1/namespaces/"+url.PathEscape(namespace)+"/pods", labelSelector,
		url.Values{"labelSelector": {labelSelector}}, resync, fallback, changed)
}

func newPodWatch(c *Client, path, selector string, query url.Values, resync, fallback time.Duration, changed func()) *PodWatch {
	// A watch is one long response: no client-wide timeout, the request's
	// context bounds it instead.
	stream := &http.Client{Transport: c.http.Transport}
	return &PodWatch{c: c, stream: stream, path: path, selector: selector, query: query, resync: resync, fallback: fallback, changed: changed, pods: map[string]Pod{}}
}

// OnPod makes the watch hand every pod it hears of to fn, one at a time:
// kind is LIST for a pod found by listing (its past is unknown), else
// ADDED, MODIFIED or DELETED. fn must not block or keep p. Call it before
// Run.
func (w *PodWatch) OnPod(fn func(kind string, p *Pod)) { w.onPod = fn }

// Pods returns the watched pods; ok is false before the first list.
func (w *PodWatch) Pods() (pods []Pod, ok bool) {
	pods, err := w.ListPods(context.Background(), w.selector)
	return pods, err == nil
}

// ListPods returns the watched pods. The selector is fixed at NewPodWatch;
// asking for another one is an error, as is asking before the first list.
func (w *PodWatch) ListPods(_ context.Context, fieldSelector string) ([]Pod, error) {
	if fieldSelector != w.selector {
		return nil, fmt.Errorf("pod watch follows %q, not %q", w.selector, fieldSelector)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.synced {
		return nil, errors.New("pod watch hasn't listed pods yet")
	}
	out := make([]Pod, 0, len(w.pods))
	for _, p := range w.pods {
		out = append(out, p)
	}
	return out, nil
}

// Pod returns one watched pod, if it matches the selector right now.
func (w *PodWatch) Pod(namespace, name string) (Pod, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	p, ok := w.pods[namespace+"/"+name]
	return p, ok
}

func podKey(p *Pod) string { return p.Metadata.Namespace + "/" + p.Metadata.Name }

// Run follows the pods until ctx is done.
func (w *PodWatch) Run(ctx context.Context) {
	backoff := time.Second
	for ctx.Err() == nil {
		rv, err := w.list(ctx)
		if err != nil {
			logging.Warnf("angryduck-controller: listing pods (%s) failed, retrying in %s: %v", w.selector, backoff, err)
			if !sleep(ctx, backoff) {
				return
			}
			backoff = min(backoff*2, time.Minute)
			continue
		}
		listed := time.Now()
		deadline := time.Now().Add(w.resync)
		for ctx.Err() == nil && time.Now().Before(deadline) {
			next, err := w.watch(ctx, rv, time.Until(deadline))
			if err == nil {
				rv = next // ended on its timeout: resume where it stopped
				continue
			}
			var se *StatusError
			if errors.As(err, &se) && se.Code == http.StatusForbidden {
				logging.Warnf("angryduck-controller: not allowed to watch pods, listing them every %s instead (add \"watch\" to the controller's ClusterRole for pods): %v", w.fallback, err)
				w.poll(ctx)
				return
			}
			if time.Since(listed) > backoff {
				backoff = time.Second // it worked for a while: a new problem
			}
			if !errors.Is(err, errGone) {
				logging.Warnf("angryduck-controller: pod watch (%s) broke, listing again in %s: %v", w.selector, backoff, err)
			}
			if !sleep(ctx, backoff) {
				return
			}
			backoff = min(backoff*2, time.Minute)
			break // relist
		}
	}
}

// list replaces the cache with a fresh list and returns its version.
func (w *PodWatch) list(ctx context.Context) (string, error) {
	lctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	pods, rv, err := w.c.listPods(lctx, w.path, w.query)
	if err != nil {
		return "", err
	}
	m := make(map[string]Pod, len(pods))
	for i := range pods {
		m[podKey(&pods[i])] = pods[i]
	}
	w.mu.Lock()
	w.pods, w.synced = m, true
	w.mu.Unlock()
	if w.onPod != nil {
		for i := range pods {
			w.onPod("LIST", &pods[i])
		}
	}
	w.changed()
	return rv, nil
}

// poll is the fallback without watch permission.
func (w *PodWatch) poll(ctx context.Context) {
	for sleep(ctx, w.fallback) {
		if _, err := w.list(ctx); err != nil {
			logging.Warnf("angryduck-controller: listing pods (%s) failed: %v", w.selector, err)
		}
	}
}

// watch follows one watch request from rv for up to max and returns the
// last version seen. A nil error means the server ended it on its timeout.
func (w *PodWatch) watch(ctx context.Context, rv string, max time.Duration) (string, error) {
	return w.c.watch(ctx, w.stream, w.path, w.query, rv, max, func(kind string, object json.RawMessage) (string, error) {
		var p Pod
		if err := json.Unmarshal(object, &p); err != nil {
			return "", err
		}
		w.mu.Lock()
		switch kind {
		case "ADDED", "MODIFIED":
			w.pods[podKey(&p)] = p
		case "DELETED": // gone, or no longer matching the selector
			delete(w.pods, podKey(&p))
		default: // BOOKMARK: only the version moved
			w.mu.Unlock()
			return p.Metadata.ResourceVersion, nil
		}
		w.mu.Unlock()
		if w.onPod != nil {
			w.onPod(kind, &p)
		}
		w.changed()
		return p.Metadata.ResourceVersion, nil
	})
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
