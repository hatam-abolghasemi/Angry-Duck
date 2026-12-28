package memlimit

import (
	"context"
	"net/http"
	"runtime/debug"
	"runtime/metrics"
	"sync"
	"sync/atomic"
	"time"

	"angryduck/internal/logging"
)

// minRetained is the freed heap worth handing back; set by
// ReleaseWhenIdle.
var minRetained atomic.Uint64

// ReleaseWhenIdle hands freed heap memory back to the OS. Go keeps heap it
// has freed for reuse and returns it only gradually; after a burst (a
// rescue, a big listing) that is a few MiB held for nothing until the next
// burst. Shortly after each burst of work ends (see Soon: every loop and
// request ends with it), if more than retained bytes are held for nothing
// (heldForNothing), it runs a collection and returns them. Nothing runs
// between bursts. The check itself reads four counters; the collection costs well
// under a millisecond at this heap size. angryduck_process_memory_bytes
// shows the effect. ctx and interval are unused, kept for callers.
func ReleaseWhenIdle(ctx context.Context, interval time.Duration, retained uint64) {
	_, _ = ctx, interval
	minRetained.Store(retained)
}

func release() {
	min := minRetained.Load()
	if min == 0 {
		return // ReleaseWhenIdle isn't running
	}
	if retained := heldForNothing(); retained > min {
		debug.FreeOSMemory()
		logging.Debugf("memlimit: released %d KiB of idle heap to the OS", retained/1024)
	}
}

// heldForNothing is heap the process holds but doesn't use: heap already
// free, plus objects allocated since the last collection beyond what that
// collection found live, i.e. the garbage a burst left that no collection
// has reached yet. Without the second part, a burst that ends before a
// collection (most of them: at GOGC 50 one runs only once the heap has grown
// by half its live size) looks like nothing to free, and its garbage stays
// until the next burst.
func heldForNothing() uint64 {
	s := []metrics.Sample{
		{Name: "/memory/classes/heap/free:bytes"},
		{Name: "/memory/classes/heap/unused:bytes"},
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/gc/heap/live:bytes"},
	}
	metrics.Read(s)
	held := s[0].Value.Uint64() + s[1].Value.Uint64()
	if objects, live := s[2].Value.Uint64(), s[3].Value.Uint64(); objects > live {
		held += objects - live
	}
	return held
}

// quiet runs once things are quiet after a burst of work.
func quiet() {
	release()
	reclaim()
}

// quietAfter is how long things must stay quiet after a burst of work
// before freed heap is handed back.
var quietAfter = 5 * time.Second

// quietDeadline bounds that wait: on a process that is never quiet for that
// long (a busy mirror, a controller a big fleet reports to), freed heap goes
// back at most this long after the work that left it.
var quietDeadline = time.Minute

var soon struct {
	mu    sync.Mutex
	t     *time.Timer
	since time.Time // the first burst quiet hasn't run after yet; zero: none
}

// Soon says a burst of work (a transfer, a request, a pass over the images)
// just ended: freed heap goes back to the OS once nothing else has called
// Soon for a few seconds, instead of at the next interval. Back-to-back
// work keeps pushing it back, up to quietDeadline, so a busy stretch pays
// for it at most once a minute.
func Soon() {
	soon.mu.Lock()
	defer soon.mu.Unlock()
	now, wait := time.Now(), quietAfter
	if soon.since.IsZero() {
		soon.since = now
	} else {
		wait = max(0, min(wait, quietDeadline-now.Sub(soon.since)))
	}
	if soon.t == nil {
		soon.t = time.AfterFunc(wait, func() {
			soon.mu.Lock()
			soon.since = time.Time{}
			soon.mu.Unlock()
			quiet()
		})
		return
	}
	soon.t.Reset(wait)
}

// AfterEach wraps h so every request it handles counts as work in flight
// (Working) and ends with Soon, except those that arrive on a schedule (see
// notWork).
func AfterEach(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if notWork(r.URL.Path) {
			h.ServeHTTP(w, r)
			return
		}
		done := Working()
		defer Soon()
		defer done()
		h.ServeHTTP(w, r)
	})
}

// notWork is the requests that arrive on a schedule whether or not there
// is work: kubelet's probes (/healthz, every 5 and 10 s), Prometheus'
// scrape (/metrics, every 15 s) and, on the controller, the workers' reports
// (/report, every 15 s from each: a few a second on a big fleet), whose
// handler calls Soon itself when one carried more than a heartbeat. Counted
// as work, they keep restarting Soon's quiet wait, and where they land close
// enough together it only ends at quietDeadline.
func notWork(path string) bool {
	return path == "/healthz" || path == "/metrics" || path == "/report"
}
