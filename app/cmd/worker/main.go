// Command angryduck-worker runs on every node (as a DaemonSet pod). It
//
//   - reports disk utilization, local images and its layer inventory to
//     the controller;
//   - pulls images from the registry when the controller makes it a seed;
//   - ships images to and from peer workers (rescue and propagation),
//     blobs first, snapshots only as a last resort;
//   - runs a pull-only registry mirror for its own containerd, answering
//     from this node or a peer before the registry, tags included;
//   - cleans up images nothing has run here for a while, when the disk is
//     getting full.
//   - repairs, in place, images registered here that can't start a
//     container (kubelet would call them present and never pull them
//     again): only the missing pieces, from peers first, then the
//     registry.
//
// It talks to containerd over its socket only (containerd's own API plus
// CRI): no node binaries, no chroot, no host PID namespace.
package main

import (
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/containerd/containerd"

	"angryduck/internal/config"
	"angryduck/internal/debugpprof"
	"angryduck/internal/features"
	"angryduck/internal/kube"
	"angryduck/internal/logging"
	"angryduck/internal/memlimit"
	"angryduck/internal/metrics"
	"angryduck/internal/registryauth"
	"angryduck/internal/registryclient"
	"angryduck/internal/sharedtoken"
	"angryduck/internal/version"
	"angryduck/internal/worker"
)

func main() {
	envFile := config.String("ENV_FILE", ".env")
	if err := config.Load(envFile); err != nil {
		log.Printf("angryduck-worker: warning: failed to load %s: %v", envFile, err)
	}
	logging.SetLevel(logging.ParseLevel(config.String("LOG_LEVEL", "info")))
	memlimit.Apply("worker")
	debugpprof.Start("worker")
	metrics.SetEventTTL(config.Duration("METRICS_EVENT_TTL_S", 15))

	nodeID := config.String("NODE_ID", "")
	if nodeID == "" {
		hostname, err := os.Hostname()
		if err != nil {
			log.Fatalf("angryduck-worker: NODE_ID not set and hostname lookup failed: %v", err)
		}
		nodeID = hostname
	}
	worker.SetMetricsNode(nodeID)
	selfAddress := config.String("SELF_ADDRESS", "")
	if selfAddress == "" {
		log.Fatalf("angryduck-worker: SELF_ADDRESS must be set to a controller-reachable host or host:port (e.g. pod IP via downward API)")
	}
	// HOST_NETWORK: the worker shares the node's network (the DaemonSet's
	// hostNetwork), so transfers skip the pod network. It then listens on
	// the node's own address only, not every interface of the node, and
	// the mirror on the node's loopback only.
	hostNetwork := config.Bool("HOST_NETWORK", false)
	listenAddr := config.String("WORKER_LISTEN_ADDR", ":18081")
	if hostNetwork {
		listenAddr = bindHost(listenAddr, config.String("POD_IP", ""))
	}
	if !strings.Contains(selfAddress, ":") {
		selfAddress = selfAddress + ":" + listenPort(listenAddr)
	}
	// Idle connections between Angry Duck processes are closed when the
	// work that used them ends, or after this long (a safety net); see
	// internal/worker/peerconns.go. Before any peer client is built.
	idleConnTimeout := config.Duration("IDLE_CONN_TIMEOUT_S", 60)
	headerTimeout := config.Duration("HTTP_HEADER_TIMEOUT_S", 10)
	countAPIConns := worker.SetPeerConns(nodeID, idleConnTimeout)
	if idleConnTimeout > 0 {
		log.Printf("angryduck-worker[%s]: idle connections to and from peers are closed when their work ends, or after %s idle", nodeID, idleConnTimeout)
	} else {
		log.Printf("angryduck-worker[%s]: idle connections to and from peers are closed when their work ends only (IDLE_CONN_TIMEOUT_S=0)", nodeID)
	}
	metricsURL := config.String("NODE_EXPORTER_URL", "http://localhost:9100/metrics")
	controllerURL := config.String("CONTROLLER_URL", "http://angryduck-controller:8080")
	reportInterval := config.Duration("REPORT_INTERVAL_S", 15)
	labelRegistry := config.Bool("METRICS_LABEL_REGISTRY", false)
	preheatAttributionInterval := config.Duration("PREHEAT_ATTRIBUTION_INTERVAL_S", 300)
	preheatAttributionRetention := config.Duration("PREHEAT_ATTRIBUTION_RETENTION_S", 360)
	runtimeKind := strings.ToLower(config.String("CONTAINER_RUNTIME", "containerd"))
	switch runtimeKind {
	case "containerd", "crictl", "ctr":
		// crictl and ctr were the CLI backends before 1.8.6; both meant
		// containerd, which is what the worker now talks to directly.
	default:
		log.Fatalf("angryduck-worker: CONTAINER_RUNTIME=%s is not supported: Angry Duck needs containerd", runtimeKind)
	}
	runtimeEndpoint := config.String("CONTAINER_RUNTIME_ENDPOINT", "unix:///run/containerd/containerd.sock")
	credsPath := config.String("REGISTRY_CREDENTIALS_PATH", "")
	creds, err := registryauth.Load(credsPath)
	if err != nil {
		log.Fatalf("angryduck-worker: failed to load registry credentials from %s: %v", credsPath, err)
	}
	if credsPath != "" {
		log.Printf("angryduck-worker: loaded credentials for %d registr(y/ies) from %s", creds.Count(), credsPath)
	}
	// Prefix for the node paths this pod mounts (the state dir, containerd's
	// config and certs.d). The manifests mount them at the same paths, so
	// it is empty; it is not a chroot.
	hostRoot := config.String("HOST_ROOT", "")
	stateDir := config.String("RESCUE_STATE_DIR", "/var/lib/angryduck")
	namespace := config.String("RESCUE_CONTAINERD_NAMESPACE", "k8s.io")
	snapshotter := config.String("CONTAINERD_SNAPSHOTTER", "overlayfs")
	feat := features.Load()
	log.Printf("angryduck-worker[%s]: features: %s", nodeID, feat)
	for _, n := range feat.Notes {
		log.Printf("angryduck-worker[%s]: %s", nodeID, n)
	}
	if v, ok := os.LookupEnv("GC_ROLLBACK_KEEP"); ok && v != "" {
		log.Printf("angryduck-worker[%s]: GC_ROLLBACK_KEEP is no longer used (removed in 1.10.0): images that go unused keep one retention copy in the cluster instead (GC_RETENTION_*)", nodeID)
	}

	log.Printf("angryduck-worker[%s]: starting: listen=%s self=%s metrics=%s controller=%s report_interval=%s containerd=%s namespace=%s snapshotter=%s",
		nodeID, listenAddr, selfAddress, metricsURL, controllerURL, reportInterval, runtimeEndpoint, namespace, snapshotter)

	// containerd restarted under a socket mounted as a single file: this
	// container can't reach the new one, so it exits for kubelet to restart
	// it (the same as a rollout restart, on this node only). Only a failed
	// dial looks; no mounts or permissions beyond the socket itself.
	staleSocket := make(chan string, 1)
	worker.OnStaleSocket(func(path string) {
		select {
		case staleSocket <- path:
		default:
		}
	})
	client, err := containerd.New(strings.TrimPrefix(runtimeEndpoint, "unix://"),
		containerd.WithDefaultNamespace(namespace), containerd.WithTimeout(10*time.Second),
		containerd.WithDialOpts(worker.ContainerdDialOptions(nodeID)))
	if err != nil {
		log.Fatalf("angryduck-worker[%s]: connecting to containerd at %s: %v", nodeID, runtimeEndpoint, err)
	}
	defer client.Close()
	if v, err := client.Version(context.Background()); err == nil {
		log.Printf("angryduck-worker[%s]: connected to containerd %s", nodeID, v.Version)
	}

	rt := worker.NewRuntime(client.Conn(), creds)
	inv := worker.NewInventory(rt)
	puller := worker.NewPuller(rt, nodeID, labelRegistry)
	reporter := worker.NewReporter(nodeID, selfAddress, metricsURL, controllerURL, reportInterval, inv)
	puller.OnSuccess(reporter.Kick)

	// One containerd store shared by everything below, so its short
	// listing cache is shared too.
	store := worker.NewContainerdStore(client, namespace, snapshotter)
	// Reading a blob file to serve it caches it, charged to this pod: give
	// those pages back once the file has been idle this long (0 keeps them).
	store.ReleasePageCache(config.Duration("PAGE_CACHE_RELEASE_AFTER_S", 30), nodeID)
	// Disk usage: statfs on containerd's content store when it is mounted
	// (the disk images fill, one system call), else node-exporter.
	diskUsage := func() (worker.UtilizationResult, error) {
		return worker.FetchRootUtilization(metricsURL, 5*time.Second)
	}
	if dir := store.UseBlobDir(config.String("CONTAINERD_ROOT", ""), filepath.Join(hostRoot, "/etc/containerd/config.toml")); dir != "" {
		diskUsage = func() (worker.UtilizationResult, error) { return worker.DiskUtilization(dir) }
		reporter.SetDiskUsage(diskUsage)
		log.Printf("angryduck-worker[%s]: reading blobs directly from %s; disk usage from statfs on it", nodeID, dir)
		if err := store.VerifyStreaming(context.Background()); err != nil {
			log.Printf("angryduck-worker[%s]: WARNING: spread streaming off: %v (set CONTAINERD_ROOT to containerd's root)", nodeID, err)
		} else if config.Bool("DIRECT_WRITES", true) {
			// Blobs straight into containerd's ingest files (directwrite.go),
			// if a probe works: the ingest directory must be writable.
			if err := store.EnableDirectWrites(context.Background(), nodeID); err != nil {
				log.Printf("angryduck-worker[%s]: direct writes off, writing blobs through containerd's content API: %v", nodeID, err)
			} else {
				log.Printf("angryduck-worker[%s]: direct writes on: blobs go straight into containerd's ingest files", nodeID)
			}
		}
	} else {
		log.Printf("angryduck-worker[%s]: containerd's content store isn't mounted (set CONTAINERD_ROOT to where it is): serving blobs through containerd's content API, disk usage from node-exporter at %s", nodeID, metricsURL)
	}
	token, tokenErr := sharedtoken.Load(config.String("RESCUE_TOKEN_PATH", "/etc/angryduck/rescue-token/token"))
	if tokenErr != nil {
		log.Printf("angryduck-worker[%s]: WARNING: no usable token (%v): rescue, propagation and the mirror's peer lookups are off, and /pull refuses every order unless AUTH_MODE=warn", nodeID, tokenErr)
		token = ""
	}
	authMode, err := sharedtoken.ParseMode(config.String("AUTH_MODE", ""))
	if err != nil {
		log.Fatalf("angryduck-worker[%s]: %v", nodeID, err)
	}
	auth := &sharedtoken.Auth{Token: token, Mode: authMode}
	reporter.SetToken(token)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var tracker *worker.LayerTracker
	if store != nil && feat.LayerInventory {
		interval := config.Duration("LAYER_SCAN_INTERVAL_S", 60)
		log.Printf("angryduck-worker[%s]: layer inventory enabled: scan_interval=%s", nodeID, interval)
		tracker = worker.NewLayerTracker(store, nodeID, interval)
		reporter.SetLayerTracker(tracker)
	}
	// containerd's events, followed once everything below that reacts to
	// them is set up (the watch starts after image cleanup): who reacts to
	// what is collected in these hooks first.
	var watch *worker.InventoryWatch
	var liveHooks []func(bool) // the event stream came up or broke
	var changedHooks []func()  // images or content changed
	var deletedHooks []func()  // an image or content was deleted
	if store != nil && feat.InventoryEvents {
		// containerd's events report pulls and removals as they happen;
		// periodic scans then only resync, and reports reuse their image
		// listing between events.
		scan := config.Duration("LAYER_SCAN_INTERVAL_S", 60)
		resync := config.Duration("LAYER_RESYNC_INTERVAL_S", 600)
		live := func(on bool) {
			reporter.SetEventsLive(on)
			if tracker != nil {
				if on {
					tracker.SetInterval(resync)
				} else {
					tracker.SetInterval(scan)
				}
			}
			for _, h := range liveHooks {
				h(on)
			}
		}
		changed := func() {
			reporter.Kick()
			for _, h := range changedHooks {
				h()
			}
		}
		// containerd's own garbage collection removes blobs a moment after
		// a deletion, without an event: one more report then.
		deletedHooks = append(deletedHooks, debounce(30*time.Second, reporter.Kick))
		log.Printf("angryduck-worker[%s]: inventory follows containerd events (namespace=%s): resync=%s, scans every %s while the stream is down", nodeID, namespace, resync, scan)
		watch = worker.NewInventoryWatch(client, namespace, nodeID, changed, live)
		watch.OnDeleted(func() {
			for _, h := range deletedHooks {
				h()
			}
		})
	}
	metrics.PublishBuildInfo("worker", version.Version, nodeID)
	go metrics.TrackProcessMemory(ctx, "worker")
	go memlimit.ReleaseWhenIdle(ctx, time.Minute, 1<<20)
	go reporter.Run(ctx)
	if preheatAttributionInterval > 0 {
		go worker.NewPreheatMonitor(rt, puller, preheatAttributionInterval, preheatAttributionRetention, nodeID).Run(ctx)
	}

	var rescue *worker.Rescue
	var pins *worker.Pins
	if store != nil && tokenErr == nil && feat.Rescue {
		rescue, pins = newRescue(ctx, nodeID, hostRoot, stateDir, store, token)
		rescue.OnSuccess(reporter.Kick)
	}
	var extra []func(*http.ServeMux)
	// The duration series of what this node turns on, created at zero once
	// it is all set up (worker.InitTimings).
	timings := worker.TimingSeries{Rescue: rescue != nil, DirectWrites: store != nil && store.DirectWrites()}
	if store != nil && tokenErr == nil && feat.Spread {
		// Blob-by-blob spreading. Registry pulls by digest use the same
		// pull secret as CRI pulls; the stream itself has no whole-request
		// timeout, SPREAD_TRANSFER_TIMEOUT_S bounds each transfer.
		platform := config.String("RESCUE_PLATFORM", "linux/"+runtime.GOARCH)
		timeout := config.Duration("SPREAD_TRANSFER_TIMEOUT_S", 1800)
		sp := worker.NewSpread(store, registryclient.New(creds, 30*time.Second, 0), token, nodeID, platform, controllerURL, timeout)
		sp.OnFinalize(reporter.Kick)
		sp.OnStale(reporter.Kick)
		extra = append(extra, sp.Register)
		// Serving blobs still arriving needs the content store mounted
		// (their ingest files); SPREAD_STREAM_ENABLED=false turns it off.
		streams := sp.Streams() && feat.SpreadStream
		if !streams {
			sp.DisableStreaming()
		}
		reporter.SetStreams(streams)
		// A transfer that stops part-way leaves its bytes for the next
		// one of the blob; SPREAD_RESUME_ENABLED=false aborts it, as
		// before 1.15.0.
		resumes := feat.SpreadResume && sp.EnableResume()
		// Unpacking layers as they arrive, instead of all at finalize;
		// SPREAD_UNPACK_ENABLED=false leaves it all to finalize.
		unpacks := false
		if a, ok := any(store).(worker.LayerApplier); ok && feat.SpreadUnpack {
			sp.EnableUnpack(a)
			unpacks = true
		}
		// Unpacking while blobs still arrive: off unless asked for, and
		// only once a probe shows this worker can write into containerd's
		// snapshots (docs/stream-unpack.md).
		// How many layers unpack at once on this node, across spreads.
		unpackSlots := config.Int("SPREAD_UNPACK_PARALLEL_MAX", 0)
		if unpackSlots <= 0 {
			unpackSlots = parallelUnpackDefault(runtime.NumCPU())
		}
		unpackStream := false
		if unpacks && feat.SpreadUnpackStream {
			switch err := store.EnableStreamUnpack(context.Background()); {
			case err != nil:
				log.Printf("angryduck-worker[%s]: WARNING: unpacking while blobs arrive is off: %v (it needs the worker's extra capabilities and containerd's %s snapshots mounted: see docs/stream-unpack.md)", nodeID, err, snapshotter)
			case !sp.EnableStreamUnpack(store):
				log.Printf("angryduck-worker[%s]: WARNING: unpacking while blobs arrive is off: it reads blobs still arriving, which needs containerd's content store mounted and SPREAD_STREAM_ENABLED", nodeID)
			default:
				// Every layer of an image unpacks while it arrives, side
				// by side, attached bottom up (spreadwhole.go).
				sp.SetUnpackSlots(unpackSlots)
				unpackStream = true
				// The files it writes leave page cache and inode records
				// charged to the worker: hand them back after each unpack.
				memlimit.SetReclaimDeadline(config.Duration("RECLAIM_DEADLINE_S", 30))
				if err := memlimit.EnableReclaim(config.String("RECLAIM_CGROUP_DIR", "/run/angryduck/cgroup")); err != nil {
					log.Printf("angryduck-worker[%s]: WARNING: memory left by unpacked files is not handed back, so it shows as the worker's until the kernel needs it: %v (see docs/stream-unpack.md)", nodeID, err)
				}
			}
		}
		// Unpacking layers side by side, where containerd can commit a
		// snapshot onto a parent (2.2+); sequential everywhere else.
		unpackParallel := 0
		if unpacks && feat.SpreadUnpackParallel {
			if err := store.EnableParallelUnpack(context.Background()); err != nil {
				// It can't stack layers itself: with stream unpacking on,
				// the worker does, for the layers it leaves to containerd.
				if aerr := store.CanExtractLanded(); unpackStream && aerr == nil && sp.EnableLandedUnpack(store) {
					unpackParallel = unpackSlots
					log.Printf("angryduck-worker[%s]: containerd unpacks landed layers side by side, this worker stacks them: %v", nodeID, err)
				} else {
					log.Printf("angryduck-worker[%s]: containerd unpacks landed layers one after another: %v", nodeID, err)
					if unpackStream && aerr != nil {
						log.Printf("angryduck-worker[%s]: WARNING: this worker can't stack them either: %v", nodeID, aerr)
					}
				}
			} else if sp.EnableParallelUnpack(store, unpackSlots) {
				unpackParallel = unpackSlots
			}
		}
		log.Printf("angryduck-worker[%s]: spread enabled: platform=%s transfer_timeout=%s streaming=%t resume=%t unpack_on_arrival=%t unpack_while_arriving=%t unpack_parallel=%d", nodeID, platform, timeout, streams, resumes, unpacks, unpackStream, unpackParallel)
		timings.Spread, timings.Unpack = true, unpacks
		timings.StreamUnpack, timings.ParallelUnpack = unpackStream, store.ParallelUnpacks()
	}

	// Images being pulled or received right now: cleanup and repair never
	// touch them.
	busy := func(names []string) bool {
		for _, n := range names {
			if puller.Pulling(n) {
				return true
			}
		}
		return rescue != nil && rescue.Busy(names)
	}

	if store != nil && feat.Repair {
		platform := config.String("RESCUE_PLATFORM", "linux/"+runtime.GOARCH)
		interval := config.Duration("IMAGE_REPAIR_INTERVAL_S", 120)
		repair := worker.NewImageRepair(store, registryclient.New(creds, 30*time.Second, 0), platform, nodeID, interval, busy, reporter.Kick)
		if tokenErr == nil {
			// Peers and the controller's wakes need the shared token.
			repair.UsePeers(token, controllerURL)
			extra = append(extra, repair.Register)
		}
		reporter.SetExclude(repair.Broken)
		deletedHooks = append(deletedHooks, repair.Deleted)
		log.Printf("angryduck-worker[%s]: image repair enabled: interval=%s, from peers=%t then the registry", nodeID, interval, tokenErr == nil)
		timings.Repair = true
		go repair.Run(ctx)
	} else if store != nil {
		log.Printf("angryduck-worker[%s]: image repair disabled (IMAGE_REPAIR_ENABLED=false): an image that can't start containers stays until removed by hand", nodeID)
	}
	worker.InitTimings(timings)

	if store != nil && feat.GC {
		// Retention marks images on the controller's orders, which need
		// the shared token; without it the cleanup runs without retention.
		retention := feat.GCRetention && tokenErr == nil
		if feat.GCRetention && tokenErr != nil {
			log.Printf("angryduck-worker[%s]: WARNING: image retention off: no usable token for the controller's orders", nodeID)
		}
		gcHigh, gcLow := config.Fraction("GC_HIGH_UTILIZATION", 0.70), config.Fraction("GC_LOW_UTILIZATION", 0.40)
		if gcLow >= gcHigh {
			log.Printf("angryduck-worker[%s]: WARNING: GC_LOW_UTILIZATION=%.2f is not below GC_HIGH_UTILIZATION=%.2f: cleanup would never know when it's done; using the defaults 0.70 and 0.40", nodeID, gcLow, gcHigh)
			gcHigh, gcLow = 0.70, 0.40
		}
		gc := worker.NewImageGC(store,
			rt.ListInUseImages,
			func() (float64, error) {
				r, err := diskUsage()
				return r.Utilization, err
			},
			busy,
			nodeID,
			worker.GCConfig{
				Interval:          config.Duration("GC_INTERVAL_S", 60),
				High:              gcHigh,
				Low:               gcLow,
				UnusedFor:         config.Duration("GC_UNUSED_FOR_S", 3600),
				Retention:         retention,
				Batch:             config.Int("GC_BATCH", 5),
				Settle:            config.Duration("GC_SETTLE_S", 10),
				ProtectSubstrings: config.StringSlice("GC_PROTECT_SUBSTRINGS", []string{"pause"}),
				StatePath:         filepath.Join(hostRoot, stateDir, "image-usage.json"),
			})
		gc.OnDone(reporter.Kick)
		if pr, ok := rt.(worker.PodRuntime); ok && feat.Companion {
			// Companions come from the cleanup's own listing, grouped by
			// pod; the controller's set comes back in report acks.
			gc.EnableCompanions(pr.ListInUsePods, pr.ImageSize, reporter.SetCompanions)
			reporter.OnCompanions(gc.SetCompanions)
			log.Printf("angryduck-worker[%s]: companion images on: sidecars of app pods are kept and reported", nodeID)
		} else if !feat.Companion {
			log.Printf("angryduck-worker[%s]: companion images disabled (COMPANION_ENABLED=false)", nodeID)
		}
		if retention {
			gc.OnState(reporter.SetImageState)
			extra = append(extra, gc.Register(token))
		} else {
			go unretain(ctx, store, nodeID)
		}
		if watch != nil {
			// Lists images and running containers only after a change.
			watch.OnContainers(gc.Changed)
			changedHooks = append(changedHooks, gc.Changed)
			liveHooks = append(liveHooks, gc.SetEventsLive)
		}
		go gc.Run(ctx)
	} else if store != nil {
		log.Printf("angryduck-worker[%s]: image cleanup disabled (GC_ENABLED=false): kubelet's own image GC is all there is", nodeID)
		go unretain(ctx, store, nodeID)
	}

	if watch != nil {
		go watch.Run(ctx)
	}

	var hosts *worker.HostsConfig
	var mirrorSrv *http.Server
	if store != nil {
		mirrorOn := feat.Mirror && tokenErr == nil
		// The mirror listens on the pod network; containerd, on the host
		// network, reaches it at the pod IP and sends a per-pod random
		// token from hosts.toml, so no other pod can use it.
		mirrorListen := mirrorListenAddr(config.String("MIRROR_LISTEN_ADDR", ":18082"), nodeID, hostNetwork)
		mirrorAddr := config.String("MIRROR_ADVERTISE_ADDR", "")
		if host, _, _ := net.SplitHostPort(mirrorListen); mirrorAddr == "" && hostNetwork && host != "" && host != "0.0.0.0" && host != "::" {
			// containerd shares the network too: it reaches the mirror
			// where it listens, an address that survives worker restarts.
			mirrorAddr = mirrorListen
		}
		if podIP := config.String("POD_IP", ""); mirrorAddr == "" && podIP != "" {
			_, port, _ := net.SplitHostPort(mirrorListen)
			mirrorAddr = net.JoinHostPort(podIP, port)
		}
		if mirrorOn && mirrorAddr == "" {
			log.Printf("angryduck-worker[%s]: WARNING: mirror off: set POD_IP (downward API) or MIRROR_ADVERTISE_ADDR", nodeID)
			mirrorOn = false
		}
		hosts = &worker.HostsConfig{
			HostRoot:  hostRoot,
			ConfigDir: config.String("MIRROR_CONTAINERD_CONFIG_DIR", "/etc/containerd/certs.d"),
			Mirror:    mirrorAddr,
			Token:     randomToken(),
			Extra:     config.StringSlice("MIRROR_REGISTRIES", nil),
			Resolve:   feat.MirrorResolve,
			NodeID:    nodeID,
		}
		mirrorUp := make(chan struct{})
		if mirrorOn {
			m := worker.NewMirror(store, nodeID, token, controllerURL)
			m.RequireClientToken(hosts.Token)
			m.SetControllerTimeouts(time.Duration(config.Int("MIRROR_CONTROLLER_TIMEOUT_MS", 1000))*time.Millisecond,
				time.Duration(config.Int("MIRROR_CONTROLLER_BACKOFF_MIN_MS", 1000))*time.Millisecond,
				time.Duration(config.Int("MIRROR_CONTROLLER_BACKOFF_MAX_MS", 10000))*time.Millisecond)
			if feat.MirrorResolve {
				timeout := time.Duration(config.Int("MIRROR_RESOLVE_TIMEOUT_MS", 1000)) * time.Millisecond
				m.EnableResolve(registryclient.New(creds, timeout, 0), timeout, config.Duration("MIRROR_RESOLVE_UNREACHABLE_TTL_S", 30),
					time.Duration(config.Int("MIRROR_RESOLVE_CONTROLLER_TIMEOUT_MS", 3000))*time.Millisecond)
				m.EnableVerify(config.String("RESCUE_PLATFORM", "linux/"+runtime.GOARCH),
					time.Duration(config.Int("MIRROR_RESOLVE_VERIFY_TIMEOUT_MS", 3000))*time.Millisecond)
			}
			extra = append(extra, m.RegisterPeer)
			mirrorSrv = &http.Server{Addr: mirrorListen, Handler: memlimit.AfterEach(m.Handler()), ReadHeaderTimeout: headerTimeout, IdleTimeout: idleConnTimeout}
			go serveMirror(ctx, nodeID, mirrorSrv, hosts, mirrorUp)
		}
		// Keep containerd's hosts.toml in step with the registries this
		// node pulls from (or remove ours when the mirror is off).
		go func() {
			if mirrorOn {
				// Never before the mirror listens: whatever else held its
				// port would get containerd's requests, and its token.
				select {
				case <-ctx.Done():
					return
				case <-mirrorUp:
				}
			}
			for {
				refs, _ := inv.Get(5 * time.Minute)
				hosts.Sync(refs, mirrorOn)
				if !mirrorOn {
					return
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(5 * time.Minute):
				}
			}
		}()
	}

	httpServer := &http.Server{Addr: listenAddr, Handler: memlimit.AfterEach(worker.NewServer(auth, puller, rescue, extra...)),
		ReadHeaderTimeout: headerTimeout, IdleTimeout: idleConnTimeout, ConnState: countAPIConns}
	go func() {
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("angryduck-worker[%s]: http server failed: %v", nodeID, err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	select {
	case <-sigCh:
		log.Printf("angryduck-worker[%s]: shutting down", nodeID)
		shutdown(nodeID, cancel, hosts, mirrorSrv, httpServer, store, pins, filepath.Join(hostRoot, stateDir))
	case path := <-staleSocket:
		log.Printf("angryduck-worker[%s]: containerd's socket %s was replaced (containerd restarted); this container still holds the old one: exiting so kubelet restarts it on the new socket", nodeID, path)
		// containerd can't be reached from here: no pins to release and
		// nothing to clean up; the next worker picks those up at startup.
		shutdown(nodeID, cancel, hosts, mirrorSrv, httpServer, nil, nil, "")
		os.Exit(1)
	}
}

// serveMirror listens on the mirror's address and serves it, closing up once
// it does. While something else holds the address, containerd isn't pointed
// at it: files an earlier worker left there are removed, pulls go straight
// to the registry, and listening is tried again.
func serveMirror(ctx context.Context, nodeID string, srv *http.Server, hosts *worker.HostsConfig, up chan<- struct{}) {
	const maxBackoff = time.Minute
	var ln net.Listener
	for backoff := time.Second; ; backoff = min(2*backoff, maxBackoff) {
		var err error
		if ln, err = net.Listen("tcp", srv.Addr); err == nil {
			break
		}
		n := hosts.RemoveStale()
		log.Printf("angryduck-worker[%s]: WARNING: mirror off, trying again in %s (removed %d hosts.toml file(s) pointing at it): %v", nodeID, backoff, n, err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
	}
	log.Printf("angryduck-worker[%s]: mirror listening on %s, containerd reaches it at %s", nodeID, srv.Addr, hosts.Mirror)
	close(up)
	if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
		n := hosts.RemoveOwn()
		log.Printf("angryduck-worker[%s]: WARNING: mirror stopped, containerd pulls from registries directly (removed %d hosts.toml file(s)): %v", nodeID, n, err)
	}
}

// shutdown runs on SIGTERM: a rollout, an eviction, or the DaemonSet being
// deleted. It fits in the pod's 30-second grace period.
//
// Every time: containerd stops being pointed at this pod (it goes straight
// to the registry until the next worker writes hosts.toml again), the
// servers stop, and rescue pins are released.
//
// When the DaemonSet itself is gone or being deleted, nothing will start
// on this node again, so it also removes what the next worker would have
// cleaned up at startup (temporary snapshots and base images) and its
// state files. If it can't tell, it keeps them: a later install picks up
// from there.
func shutdown(nodeID string, cancel context.CancelFunc, hosts *worker.HostsConfig, mirrorSrv, httpServer *http.Server,
	store *worker.ContainerdStore, pins *worker.Pins, stateDir string) {
	if hosts != nil {
		if n := hosts.RemoveOwn(); n > 0 {
			log.Printf("angryduck-worker[%s]: removed %d hosts.toml file(s): containerd pulls from registries directly", nodeID, n)
		}
	}
	cancel() // stop the loops
	ctx, done := context.WithTimeout(context.Background(), 20*time.Second)
	defer done()
	if mirrorSrv != nil {
		_ = mirrorSrv.Shutdown(ctx)
	}
	_ = httpServer.Shutdown(ctx)
	if pins != nil {
		pins.ReleaseAll(ctx)
	}
	if stateDir == "" {
		return // a restart, not an uninstall (containerd went away under us)
	}
	if !uninstalling(ctx, nodeID) {
		return
	}
	log.Printf("angryduck-worker[%s]: DaemonSet deleted: removing this node's Angry Duck state", nodeID)
	if store != nil && pins != nil {
		worker.CleanupLeftovers(ctx, store, pins, nodeID)
	}
	for _, f := range []string{"rescue-pins.json", "image-usage.json"} {
		if err := os.Remove(filepath.Join(stateDir, f)); err != nil && !os.IsNotExist(err) {
			log.Printf("angryduck-worker[%s]: removing %s: %v", nodeID, f, err)
		}
	}
	// The directory is a mount point inside the pod; empty it is all that
	// can be done from here. kubelet created it, and an empty one is harmless.
}

// uninstalling asks the API server whether this pod's DaemonSet is
// deleted or being deleted.
func uninstalling(ctx context.Context, nodeID string) bool {
	name := config.String("DAEMONSET_NAME", "angryduck-worker")
	ns := config.String("POD_NAMESPACE", kube.Namespace())
	c, err := kube.InCluster()
	if err != nil || ns == "" {
		log.Printf("angryduck-worker[%s]: can't check whether DaemonSet %s is being deleted (%v); keeping node state", nodeID, name, err)
		return false
	}
	gone, err := c.DaemonSetGone(ctx, ns, name)
	if err != nil {
		log.Printf("angryduck-worker[%s]: checking DaemonSet %s/%s: %v; keeping node state", nodeID, ns, name, err)
		return false
	}
	return gone
}

// mirrorListenAddr is where the mirror listens. On the node's network,
// containerd reaches it on the loopback, and nothing else needs to: an
// address without a host means 127.0.0.1. On the pod network, a loopback
// address (from a pre-1.8.6 config) is turned into a pod-network one, as
// containerd can't reach the pod's loopback.
func mirrorListenAddr(addr, nodeID string, hostNetwork bool) string {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		host, port = "", "18082"
	}
	if hostNetwork {
		if host == "" {
			return net.JoinHostPort("127.0.0.1", port)
		}
		return net.JoinHostPort(host, port)
	}
	if err != nil {
		return ":18082"
	}
	if host == "127.0.0.1" || host == "localhost" || host == "::1" {
		log.Printf("angryduck-worker[%s]: MIRROR_LISTEN_ADDR=%s is loopback, which containerd can't reach from the host network; listening on :%s", nodeID, addr, port)
		return ":" + port
	}
	return addr
}

func randomToken() string {
	b := make([]byte, 32)
	if _, err := crand.Read(b); err != nil {
		log.Fatalf("angryduck-worker: random token: %v", err)
	}
	return hex.EncodeToString(b)
}

// newRescue sets up the peer-to-peer image transfer used by rescue and
// propagation. It is mounted only with a valid token: its endpoints hand
// out image content.
func newRescue(ctx context.Context, nodeID, hostRoot, stateDir string, store *worker.ContainerdStore, token string) (*worker.Rescue, *worker.Pins) {
	// The worker binary is built for the node's architecture.
	platform := config.String("RESCUE_PLATFORM", "linux/"+runtime.GOARCH)
	maxConcurrent := config.Int("RESCUE_NODE_MAX_CONCURRENT", 2)
	pinTTL := config.Duration("RESCUE_PIN_TTL_S", 3600)
	pinFile := filepath.Join(hostRoot, stateDir, "rescue-pins.json")
	log.Printf("angryduck-worker[%s]: rescue enabled: platform=%s max_concurrent=%d pin_ttl=%s pin_file=%s", nodeID, platform, maxConcurrent, pinTTL, pinFile)
	pins := worker.NewPins(store, nodeID, pinTTL, pinFile)
	cleanupCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	worker.CleanupLeftovers(cleanupCtx, store, pins, nodeID)
	cancel()
	go pins.Run(ctx, time.Minute) // a release that failed is tried again a minute later
	return worker.NewRescue(store, pins, token, nodeID, platform, maxConcurrent), pins
}

// unretain takes the retention mark off every image at startup when this
// worker won't honor it (retention or the cleanup off), so no image is
// left kept for a feature that no longer runs here.
func unretain(ctx context.Context, store *worker.ContainerdStore, nodeID string) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	worker.Unretain(ctx, store, nodeID)
}

// listenPort extracts the port from a listen address like ":18081".
func listenPort(listenAddr string) string {
	idx := strings.LastIndex(listenAddr, ":")
	if idx < 0 || idx == len(listenAddr)-1 {
		return "18081"
	}
	port := listenAddr[idx+1:]
	if _, err := strconv.Atoi(port); err != nil {
		return "18081"
	}
	return port
}

// bindHost gives a listen address without a host (":18081") the host ip,
// so a worker on the node's network listens on the node's own address
// rather than on every interface of the node.
func bindHost(addr, ip string) string {
	host, port, err := net.SplitHostPort(addr)
	if err != nil || host != "" || ip == "" {
		return addr
	}
	return net.JoinHostPort(ip, port)
}

// parallelUnpackDefault is how many layers a node unpacks at once when
// SPREAD_UNPACK_PARALLEL_MAX isn't set: a quarter of its CPUs, at least 2.
// containerd does the unpacking, next to the node's workloads.
// debounce returns a func that runs fn once, d after the first of a burst
// of calls.
func debounce(d time.Duration, fn func()) func() {
	var mu sync.Mutex
	var pending bool
	return func() {
		mu.Lock()
		defer mu.Unlock()
		if pending {
			return
		}
		pending = true
		time.AfterFunc(d, func() {
			mu.Lock()
			pending = false
			mu.Unlock()
			fn()
		})
	}
}

func parallelUnpackDefault(cpus int) int {
	return max(2, cpus/4)
}
