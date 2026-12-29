package worker

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/containerd/containerd"
	"github.com/containerd/containerd/content"
	ctrdiff "github.com/containerd/containerd/diff"
	"github.com/containerd/containerd/errdefs"
	"github.com/containerd/containerd/images"
	"github.com/containerd/containerd/images/archive"
	"github.com/containerd/containerd/leases"
	"github.com/containerd/containerd/namespaces"
	"github.com/containerd/containerd/snapshots"
	"github.com/containerd/platforms"
	digest "github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"

	"angryduck/internal/logging"
)

// ContainerdStore is blobship.Store (and the mirror's, cleanup's and layer
// tracker's store) backed by containerd's own gRPC API, over its socket.
//
// Everything that needs privileges on the node (unpacking layers, mounting
// snapshots, writing files with their owners and whiteouts) happens inside
// the containerd daemon, which already has them. The worker only needs the
// socket.
type ContainerdStore struct {
	client      *containerd.Client
	namespace   string // kubelet's images live in k8s.io
	snapshotter string // what kubelet's images are unpacked with; overlayfs by default

	// Short-lived caches of the two full listings, shared by the mirror
	// (asked on every request containerd makes), rescue plans and the
	// layer inventory. Concurrent callers share one walk, and a result is
	// handed out as a shared, read-only map. Anything this store changes
	// itself drops the cache.
	digests   listing
	snapshots listing

	// blobDir is containerd's blob directory as mounted into this
	// container ("" when it isn't). Committed blobs are immutable files
	// named by digest, so they are read directly; anything not found there
	// is read through containerd's content API.
	blobDir string
	// ingestDir holds the writes still running (see OpenIngest); set with
	// blobDir.
	ingestDir string

	importsMu sync.Mutex
	importing map[string]bool // temporary name prefixes of imports running now

	// pages gives back the page cache that reading blob files brings in
	// (nil: kept, as the kernel does by default).
	pages *pageCache

	// directWrites: blobs are written straight into containerd's ingest
	// files (see directwrite.go), labelled with nodeID in metrics.
	directWrites bool
	nodeID       string

	// streamUnpack: layers are unpacked into snapshots by this worker
	// while their blobs arrive (see streamunpack.go).
	streamUnpack bool
	fineTimes    bool // the snapshots' filesystem keeps nanoseconds
	// parallelUnpack: containerd commits snapshots onto a parent, so
	// layers are unpacked side by side (see parallelunpack.go).
	parallelUnpack atomic.Bool
}

// NewContainerdStore wraps a connected client.
func NewContainerdStore(client *containerd.Client, namespace, snapshotter string) *ContainerdStore {
	if snapshotter == "" {
		snapshotter = "overlayfs"
	}
	return &ContainerdStore{client: client, namespace: namespace, snapshotter: snapshotter}
}

// ReleasePageCache makes the store give back, after a blob file has been
// idle for after, the page cache its reads brought in (see pageCache). 0
// keeps it.
func (s *ContainerdStore) ReleasePageCache(after time.Duration, nodeID string) {
	if after > 0 {
		s.pages = newPageCache(after, nodeID)
	}
}

func (s *ContainerdStore) ns(ctx context.Context) context.Context {
	return namespaces.WithNamespace(ctx, s.namespace)
}

// Invalidate drops cached listings. Call it after something outside this
// store (a pull, say) changed containerd's content.
func (s *ContainerdStore) Invalidate() { s.invalidate() }

func (s *ContainerdStore) invalidate() {
	s.digests.invalidate()
	s.snapshots.invalidate()
}

// UseBlobDir enables direct blob reads. root is containerd's root
// directory as mounted into this container ("" = read it from
// configPath, else /var/lib/containerd). It returns the blob directory
// used, or "" if it isn't there.
func (s *ContainerdStore) UseBlobDir(root, configPath string) string {
	if root == "" {
		root = containerdRoot(configPath)
	}
	dir := strings.TrimRight(root, "/") + "/io.containerd.content.v1.content/blobs/sha256"
	if st, err := os.Stat(dir); err != nil || !st.IsDir() {
		return ""
	}
	s.blobDir = dir
	s.ingestDir = filepath.Join(filepath.Dir(filepath.Dir(dir)), "ingest")
	return dir
}

// CanStream reports whether blobs still being written can be read (see
// OpenIngest): containerd's content store is mounted.
func (s *ContainerdStore) CanStream() bool { return s.ingestDir != "" }

// VerifyStreaming checks that the mounted content store is this
// containerd's: it writes a small random blob through containerd and looks
// for its file. If it isn't there (CONTAINERD_ROOT pointing at another
// daemon's store), streaming is turned off: its ingest files would never
// be found. The blob is held by a short lease and released right away.
func (s *ContainerdStore) VerifyStreaming(ctx context.Context) error {
	if s.ingestDir == "" {
		return nil
	}
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return nil
	}
	dgst := digest.FromBytes(b).String()
	lease := "angryduck-probe-" + randomSuffix()
	if err := s.CreateLease(ctx, lease, time.Minute); err != nil {
		return nil // can't check; keep it on, as before the check
	}
	defer func() { _ = s.DeleteLease(context.WithoutCancel(ctx), lease) }()
	if _, err := s.WriteBlob(ctx, lease, lease, dgst, int64(len(b)), bytes.NewReader(b)); err != nil {
		return nil
	}
	if have, _ := s.HasBlob(dgst); have {
		return nil
	}
	dir := filepath.Dir(s.ingestDir)
	s.ingestDir = ""
	return fmt.Errorf("a blob just written through containerd isn't in %s: not this containerd's content store", dir)
}

// OpenIngest opens the data file of the write running under ref (see
// WriteBlob), so a peer can be served bytes before the blob is committed.
//
// containerd's local content store keeps a write in ingest/<dir>/data and
// the ref it runs under in ingest/<dir>/ref. Through the metadata store
// that ref is "<namespace>/<sequence>/<ref>", and <dir> is a hash of it,
// so the directory is found by reading the ref files. Committing renames
// data to blobs/sha256/<digest>: the file opened here stays the same file
// and stays readable, so a reader keeps going through the commit.
func (s *ContainerdStore) OpenIngest(ref string) (*os.File, error) {
	if s.ingestDir == "" {
		return nil, errors.New("content store not mounted")
	}
	entries, err := os.ReadDir(s.ingestDir)
	if err != nil {
		return nil, err
	}
	prefix, suffix := s.namespace+"/", "/"+ref
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		b, err := os.ReadFile(filepath.Join(s.ingestDir, e.Name(), "ref"))
		if err != nil {
			continue // finished or aborted meanwhile
		}
		full := string(b)
		if !strings.HasPrefix(full, prefix) || !strings.HasSuffix(full, suffix) {
			continue
		}
		seq := strings.TrimSuffix(strings.TrimPrefix(full, prefix), suffix)
		if seq == "" || strings.Trim(seq, "0123456789") != "" {
			continue
		}
		return os.Open(filepath.Join(s.ingestDir, e.Name(), "data"))
	}
	return nil, os.ErrNotExist
}

// writeObserver follows a WriteBlob: opened once the write starts from
// zero, wrote with the bytes containerd has written so far, each time
// they grow. The bytes up to that count can be read from the ingest file.
type writeObserver interface {
	opened(at int64) // the ingest file holds the write's first at bytes
	wrote(total int64)
}

type writeObserverKey struct{}

// withWriteObserver makes WriteBlob calls under ctx report to obs.
func withWriteObserver(ctx context.Context, obs writeObserver) context.Context {
	return context.WithValue(ctx, writeObserverKey{}, obs)
}

func writeObserverFrom(ctx context.Context) writeObserver {
	obs, _ := ctx.Value(writeObserverKey{}).(writeObserver)
	return obs
}

// observedWriter reports every write containerd acknowledged: a remote
// content write returns once containerd wrote the bytes to the ingest file.
type observedWriter struct {
	w     io.Writer
	obs   writeObserver
	total int64
}

func (o *observedWriter) Write(p []byte) (int, error) {
	n, err := o.w.Write(p)
	if n > 0 {
		o.total += int64(n)
		o.obs.wrote(o.total)
	}
	return n, err
}

// containerdRoot reads the top-level root setting from containerd's
// config file, defaulting to /var/lib/containerd.
func containerdRoot(configPath string) string {
	const def = "/var/lib/containerd"
	b, err := os.ReadFile(configPath)
	if err != nil {
		return def
	}
	for _, line := range strings.Split(string(b), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "[") {
			break // top-level keys come before the first table
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok || strings.TrimSpace(k) != "root" {
			continue
		}
		v = strings.TrimSpace(v)
		if i := strings.Index(v, "#"); i >= 0 {
			v = strings.TrimSpace(v[:i])
		}
		if v = strings.Trim(v, `"'`); strings.HasPrefix(v, "/") {
			return v
		}
	}
	return def
}

// --- blobs ---

// openBlob opens a committed blob straight from the content store. ok is
// false when direct reads are off or the file isn't there; callers then
// go through the content API. Call release once done reading: it lets the
// page cache the reads brought in go (see pageCache).
func (s *ContainerdStore) openBlob(dgst string) (f *os.File, size int64, release func(), ok bool) {
	if s.blobDir == "" || !validDigest(dgst) {
		return nil, 0, nil, false
	}
	path := s.blobDir + "/" + strings.TrimPrefix(dgst, "sha256:")
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, nil, false
	}
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() {
		f.Close()
		return nil, 0, nil, false
	}
	return f, st.Size(), s.pages.open(f, path, st.Size()), true
}

// servedFile is a blob file handed out to be served. It is still the
// *os.File underneath (fileOf unwraps it, so a response sends it with
// sendfile), and closing it lets its page cache go.
type servedFile struct {
	*os.File
	release func()
}

func (f *servedFile) Close() error {
	err := f.File.Close()
	f.release()
	return err
}

// fileOf returns r with a servedFile unwrapped, directly or under an
// io.LimitedReader: the net package only sends an *os.File (or a
// LimitedReader of one) with sendfile.
func fileOf(r io.Reader) io.Reader {
	switch v := r.(type) {
	case *servedFile:
		return v.File
	case *io.LimitedReader:
		if sf, ok := v.R.(*servedFile); ok {
			return &io.LimitedReader{R: sf.File, N: v.N}
		}
	}
	return r
}

// HasBlob reports whether a committed blob is on disk. known is false when
// direct reads are off, and the caller must ask Digests instead.
func (s *ContainerdStore) HasBlob(dgst string) (have, known bool) {
	if s.blobDir == "" {
		return false, false
	}
	if !validDigest(dgst) {
		return false, true
	}
	st, err := os.Stat(s.blobDir + "/" + strings.TrimPrefix(dgst, "sha256:"))
	return err == nil && st.Mode().IsRegular(), true
}

// copyContext copies a blob file to w. Local file reads don't block the
// way a network read does; cancellation reaches us through w, whose
// consumer (an HTTP client, an import pipe) goes away when ctx ends.
func copyContext(ctx context.Context, w io.Writer, f io.Reader) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return io.Copy(w, f)
}

// rpcChunk is the read and write size for streams through containerd's
// content API, where every call is a gRPC round trip.
const rpcChunk = 1 << 20

// copyBlob writes a committed blob to w: straight from the content store
// directory when it is mounted, otherwise through the content API in
// rpcChunk reads.
func (s *ContainerdStore) copyBlob(ctx context.Context, w io.Writer, desc ocispec.Descriptor) (int64, error) {
	if f, _, release, ok := s.openBlob(desc.Digest.String()); ok {
		defer release()
		defer f.Close()
		return copyContext(ctx, w, f)
	}
	ra, err := s.client.ContentStore().ReaderAt(ctx, desc)
	if err != nil {
		return 0, err
	}
	defer ra.Close()
	r, done := contentReader(ra)
	defer done()
	return copyContext(ctx, w, r)
}

// contentReader reads a blob through the content API in rpcChunk calls
// instead of the 32 KiB io.Copy would ask for, each a new gRPC stream. Its
// buffer is pooled: call done once finished with the reader.
func contentReader(ra content.ReaderAt) (r io.Reader, done func()) {
	br := chunkReaders.Get().(*bufio.Reader)
	br.Reset(content.NewReader(ra))
	return br, func() {
		br.Reset(nil)
		chunkReaders.Put(br)
	}
}

// chunkReaders and chunkWriters pool the rpcChunk buffers of reads and
// writes through containerd's content API, so a transfer doesn't allocate
// (and leave behind for the collector) a MiB per blob.
var (
	chunkReaders = sync.Pool{New: func() any { return bufio.NewReaderSize(nil, rpcChunk) }}
	chunkWriters = sync.Pool{New: func() any { return bufio.NewWriterSize(nil, rpcChunk) }}
)

// chunkWriter returns a pooled rpcChunk-buffered writer to w. Call done
// once finished with it (after Flush, or after giving up).
func chunkWriter(w io.Writer) (bw *bufio.Writer, done func()) {
	bw = chunkWriters.Get().(*bufio.Writer)
	bw.Reset(w)
	return bw, func() {
		bw.Reset(nil)
		chunkWriters.Put(bw)
	}
}

// openContent opens a blob through containerd's content API.
func (s *ContainerdStore) openContent(ctx context.Context, dgst string) (content.ReaderAt, error) {
	d, err := digest.Parse(dgst)
	if err != nil {
		return nil, err
	}
	cs := s.client.ContentStore()
	info, err := cs.Info(ctx, d)
	if err != nil {
		return nil, err
	}
	return cs.ReaderAt(ctx, ocispec.Descriptor{Digest: d, Size: info.Size})
}

// ReadBlob reads a whole blob into memory, refusing anything above max.
func (s *ContainerdStore) ReadBlob(ctx context.Context, dgst string, max int64) ([]byte, error) {
	if f, size, release, ok := s.openBlob(dgst); ok {
		defer release()
		defer f.Close()
		if size > max {
			return nil, fmt.Errorf("blob %s is larger than %d bytes", dgst, max)
		}
		b := make([]byte, size)
		if _, err := io.ReadFull(f, b); err != nil {
			return nil, fmt.Errorf("reading blob %s: %w", dgst, err)
		}
		return b, nil
	}
	ctx = s.ns(ctx)
	ra, err := s.openContent(ctx, dgst)
	if err != nil {
		return nil, err
	}
	defer ra.Close()
	if ra.Size() > max {
		return nil, fmt.Errorf("blob %s is larger than %d bytes", dgst, max)
	}
	b := make([]byte, ra.Size())
	if _, err := ra.ReadAt(b, 0); err != nil && !(errors.Is(err, io.EOF) && int64(len(b)) == ra.Size()) {
		return nil, fmt.Errorf("reading blob %s: %w", dgst, err)
	}
	return b, nil
}

// StreamBlob writes a blob to w and checks the byte count, so a blob that
// doesn't match its descriptor never passes silently.
func (s *ContainerdStore) StreamBlob(ctx context.Context, dgst string, size int64, w io.Writer) error {
	var r io.Reader
	var have int64
	if f, n, release, ok := s.openBlob(dgst); ok {
		defer release()
		defer f.Close()
		r, have = f, n
	} else {
		ra, err := s.openContent(s.ns(ctx), dgst)
		if err != nil {
			return err
		}
		defer ra.Close()
		cr, done := contentReader(ra)
		defer done()
		r, have = cr, ra.Size()
	}
	if have != size {
		return fmt.Errorf("blob %s: have %d bytes, expected %d", dgst, have, size)
	}
	n, err := copyContext(ctx, w, r)
	if err == nil && n != size {
		err = fmt.Errorf("blob %s: got %d bytes, expected %d", dgst, n, size)
	}
	return err
}

// OpenContent opens a blob to serve it, with its size: the file in the
// content store when it is mounted, so an HTTP response can hand it to
// sendfile, otherwise a reader over containerd's content API. The reader
// on the other end (containerd for the mirror, WriteBlob for a peer)
// checks the digest.
func (s *ContainerdStore) OpenContent(ctx context.Context, dgst string) (io.ReadCloser, int64, error) {
	if f, n, release, ok := s.openBlob(dgst); ok {
		return &servedFile{File: f, release: release}, n, nil
	}
	ra, err := s.openContent(s.ns(ctx), dgst)
	if err != nil {
		return nil, 0, err
	}
	r, done := contentReader(ra)
	return &readCloser{Reader: r, ra: ra, done: done}, ra.Size(), nil
}

// readCloser reads a blob through the content API; closing it gives its
// pooled buffer back.
type readCloser struct {
	io.Reader
	ra   io.Closer
	done func()
	once sync.Once
}

func (r *readCloser) Close() error {
	err := r.ra.Close()
	r.once.Do(r.done)
	return err
}

// Digests lists every blob digest in the namespace's content store. The
// returned map is shared: callers must not modify it.
func (s *ContainerdStore) Digests(ctx context.Context) (map[string]bool, error) {
	return s.digests.get(ctx, s.listDigests)
}

func (s *ContainerdStore) listDigests(ctx context.Context) (map[string]bool, error) {
	release, err := acquireListing(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	return leanContentDigests(s.ns(ctx), s.client.Conn())
}

// --- images ---

// Resolve returns the media type and digest image points at.
func (s *ContainerdStore) Resolve(ctx context.Context, image string) (string, string, error) {
	img, err := s.client.ImageService().Get(s.ns(ctx), image)
	if err != nil {
		if errdefs.IsNotFound(err) {
			return "", "", fmt.Errorf("image %s not found in containerd namespace %s", image, s.namespace)
		}
		return "", "", err
	}
	return img.Target.MediaType, img.Target.Digest.String(), nil
}

// Target returns the digest image points at and when it last changed.
func (s *ContainerdStore) Target(ctx context.Context, image string) (string, time.Time, error) {
	img, err := s.client.ImageService().Get(s.ns(ctx), image)
	if err != nil {
		return "", time.Time{}, err
	}
	return img.Target.Digest.String(), img.UpdatedAt, nil
}

// Import imports an OCI archive the way `ctr images import --platform`
// does: names come from index.json, then each image is unpacked for the
// platform. Unpacking skips every layer whose chainID snapshot already
// exists, so the archive needs no blob for those layers.
//
// Unlike containerd's own import, a name is only published once its image
// is unpacked. containerd's import registers the names first and leaves
// unpacking to the caller; if the unpack then fails (a layer the archive
// left out because a snapshot or blob "was already here" got garbage
// collected meanwhile), the name stays behind pointing at an image that
// can't be unpacked. kubelet sees that image as present, never pulls it
// again, and every container create fails with "failed to get reader from
// content store". So the archive's names are swapped for temporary ones
// on the way in, the images are unpacked under those, and only then do the
// real names point at them. A failed import leaves every real name exactly
// as it was.
func (s *ContainerdStore) Import(ctx context.Context, r io.Reader, platform string) error {
	defer s.invalidate()
	spec, err := platforms.Parse(platform)
	if err != nil {
		return err
	}
	match := platforms.OnlyStrict(spec)
	ctx, done, err := s.client.WithLease(s.ns(ctx), leases.WithRandomID(), leases.WithExpiration(time.Hour))
	if err != nil {
		return err
	}
	defer done(context.WithoutCancel(ctx))

	ren := newImportRenamer(importTempPrefix + randomSuffix())
	s.importStarted(ren.prefix)
	defer s.importEnded(ren.prefix)
	pr, pw := io.Pipe()
	go func() { pw.CloseWithError(ren.rewrite(r, pw)) }()
	registering := time.Now()
	imgs, err := s.client.Import(ctx, pr,
		containerd.WithImageRefTranslator(archive.AddRefPrefix("import-"+time.Now().Format("2006-01-02"))),
		containerd.WithImportPlatform(match),
		containerd.WithAllPlatforms(false),
	)
	pr.CloseWithError(errImportEnded)
	if err != nil {
		// containerd creates names only after reading the whole archive,
		// so a failed import created none... except when it failed while
		// creating them: drop any temporary one that made it.
		s.dropTemps(ctx, ren.temps())
		return fmt.Errorf("import: %w", err)
	}
	observeImport(ctx, "register", registering)
	return s.unpackAndPublish(ctx, imgs, ren, match)
}

// importTempPrefix names the temporary images Import unpacks under. They
// live for one import; the image repair removes any a killed worker left.
const importTempPrefix = tempImageHost + "import/"

func (s *ContainerdStore) importStarted(prefix string) {
	s.importsMu.Lock()
	defer s.importsMu.Unlock()
	if s.importing == nil {
		s.importing = map[string]bool{}
	}
	s.importing[prefix] = true
}

func (s *ContainerdStore) importEnded(prefix string) {
	s.importsMu.Lock()
	defer s.importsMu.Unlock()
	delete(s.importing, prefix)
}

// ImportInFlight reports whether temporary name belongs to an import
// running now.
func (s *ContainerdStore) ImportInFlight(name string) bool {
	prefix, _, _ := strings.Cut(name, ":")
	s.importsMu.Lock()
	defer s.importsMu.Unlock()
	return s.importing[prefix]
}

// unpackAndPublish unpacks every imported image, then points each real
// name at its image and removes the temporary names. Nothing is published
// unless every image unpacked.
func (s *ContainerdStore) unpackAndPublish(ctx context.Context, imgs []images.Image, ren *importRenamer, match platforms.MatchComparer) error {
	temps := ren.temps()
	defer s.dropTemps(ctx, temps)
	unpacking := time.Now()
	for _, img := range imgs {
		if err := containerd.NewImageWithPlatform(s.client, img, match).Unpack(ctx, s.snapshotter); err != nil {
			name := img.Name
			if real, ok := ren.real(img.Name); ok {
				name = real
			} else {
				// Not renamed (an archive naming its image some other way
				// than io.containerd.image.name): containerd already
				// registered it under its real name. Take it back.
				s.dropTemps(ctx, []string{img.Name})
			}
			return fmt.Errorf("unpacking %s: %w", name, err)
		}
	}
	observeImport(ctx, "unpack", unpacking)
	publishing := time.Now()
	is := s.client.ImageService()
	for _, img := range imgs {
		real, ok := ren.real(img.Name)
		if !ok {
			continue // registered under its own name already
		}
		pub := images.Image{Name: real, Target: img.Target, Labels: img.Labels}
		if err := putImage(ctx, is, pub); err != nil {
			return fmt.Errorf("registering %s: %w", real, err)
		}
	}
	observeImport(ctx, "publish", publishing)
	return nil
}

// putImage points img.Name at img.Target, creating the name if needed, the
// way containerd's import does.
func putImage(ctx context.Context, is images.Store, img images.Image) error {
	for attempt := 0; attempt < 3; attempt++ {
		_, err := is.Update(ctx, img, "target")
		if err == nil || !errdefs.IsNotFound(err) {
			return err
		}
		_, err = is.Create(ctx, img)
		if err == nil || !errdefs.IsAlreadyExists(err) {
			return err
		}
		// Created by someone else between the two calls: update it.
	}
	return fmt.Errorf("image %s keeps changing under us", img.Name)
}

// dropTemps removes temporary image names, best effort, on a context of
// its own so it still runs when the import's was cancelled.
func (s *ContainerdStore) dropTemps(ctx context.Context, names []string) {
	if len(names) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	for _, n := range names {
		if err := s.client.ImageService().Delete(ctx, n); err != nil && !errdefs.IsNotFound(err) {
			logging.Warnf("angryduck-worker: removing temporary image %s: %v (removed at the next start)", n, err)
		}
	}
}

// importRenamer rewrites an OCI archive's index.json on its way into
// containerd, replacing each io.containerd.image.name with a temporary
// name, and remembers which is which.
type importRenamer struct {
	prefix string
	mu     sync.Mutex
	toReal map[string]string
}

func newImportRenamer(prefix string) *importRenamer {
	return &importRenamer{prefix: prefix, toReal: map[string]string{}}
}

func (ir *importRenamer) real(temp string) (string, bool) {
	ir.mu.Lock()
	defer ir.mu.Unlock()
	r, ok := ir.toReal[temp]
	return r, ok
}

func (ir *importRenamer) temps() []string {
	ir.mu.Lock()
	defer ir.mu.Unlock()
	out := make([]string, 0, len(ir.toReal))
	for t := range ir.toReal {
		out = append(out, t)
	}
	sort.Strings(out)
	return out
}

// maxIndexJSON caps the index.json read into memory (real ones: < 1 KB
// here, a few KB for big multi-platform images).
const maxIndexJSON = 4 << 20

// rewrite copies the tar stream from r to w, rewriting index.json.
// Everything else, blobs included, streams through untouched.
func (ir *importRenamer) rewrite(r io.Reader, w io.Writer) error {
	tr := tar.NewReader(r)
	tw := tar.NewWriter(w)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if path.Clean(strings.TrimPrefix(h.Name, "./")) != "index.json" || h.Typeflag != tar.TypeReg {
			if err := tw.WriteHeader(h); err != nil {
				return err
			}
			if _, err := io.Copy(tw, tr); err != nil {
				return err
			}
			continue
		}
		b, err := io.ReadAll(io.LimitReader(tr, maxIndexJSON+1))
		if err != nil {
			return err
		}
		if len(b) > maxIndexJSON {
			return errors.New("index.json too large")
		}
		if b, err = ir.renameIndex(b); err != nil {
			return err
		}
		h.Size = int64(len(b))
		if err := tw.WriteHeader(h); err != nil {
			return err
		}
		if _, err := tw.Write(b); err != nil {
			return err
		}
	}
	return tw.Close()
}

// renameIndex swaps every manifest's io.containerd.image.name for a
// temporary name, keeping every other field as it was.
func (ir *importRenamer) renameIndex(b []byte) ([]byte, error) {
	var idx map[string]json.RawMessage
	if err := json.Unmarshal(b, &idx); err != nil {
		return nil, fmt.Errorf("parsing index.json: %w", err)
	}
	var manifests []map[string]json.RawMessage
	if raw, ok := idx["manifests"]; ok {
		if err := json.Unmarshal(raw, &manifests); err != nil {
			return nil, fmt.Errorf("parsing index.json manifests: %w", err)
		}
	}
	ir.mu.Lock()
	defer ir.mu.Unlock()
	for i, m := range manifests {
		raw, ok := m["annotations"]
		if !ok {
			continue
		}
		var ann map[string]string
		if err := json.Unmarshal(raw, &ann); err != nil {
			return nil, fmt.Errorf("parsing index.json annotations: %w", err)
		}
		real := ann[images.AnnotationImageName]
		if real == "" {
			continue
		}
		temp := fmt.Sprintf("%s:%d", ir.prefix, len(ir.toReal))
		ir.toReal[temp] = real
		ann[images.AnnotationImageName] = temp
		nb, err := json.Marshal(ann)
		if err != nil {
			return nil, err
		}
		manifests[i]["annotations"] = nb
	}
	mb, err := json.Marshal(manifests)
	if err != nil {
		return nil, err
	}
	idx["manifests"] = mb
	return json.Marshal(idx)
}

// HoldContent adds blob dgst to lease, so containerd's garbage collector
// keeps it until the lease goes, and reports whether the blob is in the
// content store now (asked from containerd, not from a cached listing). A
// blob that isn't there isn't held.
func (s *ContainerdStore) HoldContent(ctx context.Context, lease, dgst string) (bool, error) {
	d, err := digest.Parse(dgst)
	if err != nil {
		return false, err
	}
	return s.hold(ctx, lease, leases.Resource{ID: dgst, Type: "content"}, func(ctx context.Context) error {
		_, err := s.client.ContentStore().Info(ctx, d)
		return err
	})
}

// HoldSnapshot adds committed snapshot key to lease and reports whether it
// exists now, like HoldContent. A snapshot keeps its parents.
func (s *ContainerdStore) HoldSnapshot(ctx context.Context, lease, key string) (bool, error) {
	return s.hold(ctx, lease, leases.Resource{ID: key, Type: "snapshots/" + s.snapshotter}, func(ctx context.Context) error {
		_, err := s.snapshotterSvc().Stat(ctx, key)
		return err
	})
}

// hold adds res to lease first and checks it exists second: checked the
// other way round, the garbage collector could free it in between.
func (s *ContainerdStore) hold(ctx context.Context, lease string, res leases.Resource, exists func(context.Context) error) (bool, error) {
	ctx = s.ns(ctx)
	lm := s.client.LeasesService()
	l := leases.Lease{ID: lease}
	if err := lm.AddResource(ctx, l, res); err != nil && !errdefs.IsAlreadyExists(err) {
		return false, err
	}
	err := exists(ctx)
	if err == nil {
		return true, nil
	}
	_ = lm.DeleteResource(ctx, l, res) // nothing to hold
	if errdefs.IsNotFound(err) {
		return false, nil
	}
	return false, err
}

// ImageNames lists every image name in the namespace.
func (s *ContainerdStore) ImageNames(ctx context.Context) ([]string, error) {
	targets, err := s.ImageTargets(ctx)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(targets))
	for n := range targets {
		names = append(names, n)
	}
	return names, nil
}

// ImageTargets maps every image name to the digest it points at.
func (s *ContainerdStore) ImageTargets(ctx context.Context) (map[string]string, error) {
	targets, _, _, err := s.ImageTargetsLabeled(ctx, "")
	return targets, err
}

// ImageTargetsLabeled is ImageTargets plus, from the same listing, the
// value of label on every target that carries it on any of its names.
// labeled is nil when no image carries it. pinned is the targets containerd
// must keep (see pinnedLabel), nil when there are none.
func (s *ContainerdStore) ImageTargetsLabeled(ctx context.Context, label string) (targets, labeled map[string]string, pinned map[string]bool, err error) {
	release, err := acquireListing(ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	defer release()
	targets = make(map[string]string)
	err = leanImages(s.ns(ctx), s.client.Conn(), label, func(name, d, v string, pin bool) {
		targets[name] = d
		if pin {
			if pinned == nil {
				pinned = map[string]bool{}
			}
			pinned[d] = true
		}
		if label != "" && v != "" {
			if labeled == nil {
				labeled = map[string]string{}
			}
			labeled[d] = v
		}
	})
	if err != nil {
		return nil, nil, nil, err
	}
	return targets, labeled, pinned, nil
}

// SetImageLabel sets label to value on image names, or removes it with
// value "". Only that label changes. Names already gone are skipped.
func (s *ContainerdStore) SetImageLabel(ctx context.Context, label, value string, names ...string) error {
	if len(names) == 0 {
		return nil
	}
	ctx = s.ns(ctx)
	is := s.client.ImageService()
	var errs []error
	for _, n := range names {
		img := images.Image{Name: n}
		if value != "" {
			img.Labels = map[string]string{label: value}
		}
		// A field path naming a label absent from img.Labels removes it.
		if _, err := is.Update(ctx, img, "labels."+label); err != nil && !errdefs.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("%s: %w", n, err))
		}
	}
	return errors.Join(errs...)
}

// DeleteImages removes image names. containerd's garbage collector then
// frees whatever content and snapshots no remaining image references.
// Names already gone are not an error.
func (s *ContainerdStore) DeleteImages(ctx context.Context, names ...string) error {
	if len(names) == 0 {
		return nil
	}
	defer s.invalidate()
	ctx = s.ns(ctx)
	var errs []error
	for _, n := range names {
		if err := s.client.ImageService().Delete(ctx, n); err != nil && !errdefs.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("%s: %w", n, err))
		}
	}
	return errors.Join(errs...)
}

// DeleteContent removes one blob from the content store, whatever
// references it, file included. Only for a blob that is here but
// unusable: containerd keeps an existing blob when the same digest is
// written again, so a corrupted copy has to go before a good one can land.
//
// Deleting only drops this namespace's record of the blob; the file stays
// until containerd's garbage collector runs, and a write of the same
// digest meanwhile would adopt the corrupted file. So the collector is run
// right away (deleting an empty lease synchronously does that). Rare, and
// the same work containerd does after every image removal.
func (s *ContainerdStore) DeleteContent(ctx context.Context, dgst string) error {
	d, err := digest.Parse(dgst)
	if err != nil {
		return err
	}
	defer s.invalidate()
	ctx = s.ns(ctx)
	if err := s.client.ContentStore().Delete(ctx, d); err != nil && !errdefs.IsNotFound(err) {
		return err
	}
	lm := s.client.LeasesService()
	l, err := lm.Create(ctx, leases.WithRandomID(), leases.WithExpiration(time.Minute))
	if err != nil {
		return fmt.Errorf("running garbage collection: %w", err)
	}
	if err := lm.Delete(ctx, l, leases.SynchronousDelete); err != nil {
		return fmt.Errorf("running garbage collection: %w", err)
	}
	return nil
}

// --- snapshots ---
//
// Snapshot shipping moves a layer between nodes when no node has its
// compressed blob (containerd's discard_unpacked_layers). Both ends go
// through containerd's diff service: the source asks it for the layer as
// an OCI tar of what changed between the snapshot and its parent, and the
// receiver asks it to apply that tar onto a fresh snapshot of the parent.
// containerd does the mounting and writes owners, modes, xattrs and
// whiteouts itself, so the worker needs no capabilities for it.

// gcRootLabel pins a snapshot against containerd's garbage collector while
// nothing references it yet: between its commit and the image import that
// makes the image point at it.
const gcRootLabel = "containerd.io/gc.root"

// tempLeaseTTL bounds how long a crashed worker's temporary views, staged
// layers and work-in-progress snapshots survive: they are all held by a
// lease, and containerd's GC frees them once it expires.
const tempLeaseTTL = time.Hour

func (s *ContainerdStore) snapshotterSvc() snapshots.Snapshotter {
	return s.client.SnapshotService(s.snapshotter)
}

// Snapshots lists every snapshot key. The returned map is shared: callers
// must not modify it.
func (s *ContainerdStore) Snapshots(ctx context.Context) (map[string]bool, error) {
	return s.snapshots.get(ctx, s.listSnapshots)
}

func (s *ContainerdStore) listSnapshots(ctx context.Context) (map[string]bool, error) {
	release, err := acquireListing(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	return leanSnapshotNames(s.ns(ctx), s.client.Conn(), s.snapshotter)
}

// ExportSnapshot writes committed snapshot chainID as an uncompressed OCI
// layer tar: containerd's diff of it against its parent.
func (s *ContainerdStore) ExportSnapshot(ctx context.Context, chainID, parent string, w io.Writer) error {
	ctx, done, err := s.client.WithLease(s.ns(ctx), leases.WithRandomID(), leases.WithExpiration(tempLeaseTTL))
	if err != nil {
		return err
	}
	// The diff blob is only held by this lease; dropping it lets GC free
	// it. It is never deleted directly: its digest could, in principle,
	// equal a real uncompressed layer some image uses.
	defer done(context.WithoutCancel(ctx))

	sn := s.snapshotterSvc()
	info, err := sn.Stat(ctx, chainID)
	if err != nil {
		return err
	}
	if info.Kind != snapshots.KindCommitted {
		return fmt.Errorf("snapshot %s is not committed", chainID)
	}
	if info.Parent != parent {
		return fmt.Errorf("snapshot %s has parent %q, expected %q", chainID, info.Parent, parent)
	}

	// Views named with a temp prefix, so the startup cleanup also finds
	// any a crash left behind.
	lowerKey := "angryduck-view-" + randomSuffix()
	lower, err := sn.View(ctx, lowerKey, parent)
	if err != nil {
		return fmt.Errorf("view of parent %q: %w", parent, err)
	}
	defer removeQuietly(ctx, sn, lowerKey)
	upperKey := "angryduck-view-" + randomSuffix()
	upper, err := sn.View(ctx, upperKey, chainID)
	if err != nil {
		return fmt.Errorf("view of %s: %w", chainID, err)
	}
	defer removeQuietly(ctx, sn, upperKey)

	desc, err := s.client.DiffService().Compare(ctx, lower, upper,
		ctrdiff.WithMediaType(ocispec.MediaTypeImageLayer),
		ctrdiff.WithReference("angryduck-export-"+randomSuffix()))
	if err != nil {
		return fmt.Errorf("diff of %s: %w", chainID, err)
	}
	n, err := s.copyBlob(ctx, w, desc)
	if err == nil && n != desc.Size {
		err = fmt.Errorf("layer of %s: wrote %d bytes, expected %d", chainID, n, desc.Size)
	}
	return err
}

// ApplySnapshot stages the OCI layer tar from r in the content store, runs
// verify, then has containerd apply it onto a new snapshot of parent and
// commits that as chainID, pinned against GC.
func (s *ContainerdStore) ApplySnapshot(ctx context.Context, chainID, parent string, r io.Reader, verify func() error) error {
	defer s.invalidate()
	ctx, done, err := s.client.WithLease(s.ns(ctx), leases.WithRandomID(), leases.WithExpiration(tempLeaseTTL))
	if err != nil {
		return err
	}
	defer done(context.WithoutCancel(ctx))

	cs := s.client.ContentStore()
	cw, err := content.OpenWriter(ctx, cs, content.WithRef("angryduck-apply-"+randomSuffix()))
	if err != nil {
		return err
	}
	// Every Write to a content writer is one synchronous round trip to
	// containerd. Batch them: 1 MiB per call instead of io.Copy's 32 KiB.
	bw, bwDone := chunkWriter(cw)
	n, err := io.Copy(bw, r)
	if err == nil {
		err = bw.Flush()
	}
	bwDone()
	if err != nil {
		cw.Close()
		return fmt.Errorf("staging layer: %w", err)
	}
	if err := verify(); err != nil {
		cw.Close()
		return err
	}
	dgst := cw.Digest()
	if err := cw.Commit(ctx, n, dgst); err != nil && !errdefs.IsAlreadyExists(err) {
		cw.Close()
		return fmt.Errorf("staging layer: %w", err)
	}
	cw.Close()
	desc := ocispec.Descriptor{MediaType: ocispec.MediaTypeImageLayer, Digest: dgst, Size: n}

	sn := s.snapshotterSvc()
	pin := snapshots.WithLabels(map[string]string{gcRootLabel: "angryduck-rescue"})
	key := "angryduck-rescue-" + randomSuffix()
	mounts, err := sn.Prepare(ctx, key, parent, pin)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			removeQuietly(ctx, sn, key)
		}
	}()
	if _, err := s.client.DiffService().Apply(ctx, desc, mounts); err != nil {
		return fmt.Errorf("applying layer: %w", err)
	}
	if err := sn.Commit(ctx, chainID, key, pin); err != nil {
		if errdefs.IsAlreadyExists(err) {
			// Another rescue or pull created it meanwhile. Theirs is as
			// good as ours; drop ours (the deferred remove) and use it.
			return nil
		}
		return err
	}
	committed = true
	return nil
}

// errParentMissing: a layer can't be unpacked before the one below it.
var errParentMissing = errors.New("the layer below isn't unpacked yet")

// LayerSpec is one layer blob already in the content store, placed in its
// image: the chainID its snapshot is committed under and the chainID of
// the layer below ("" for the bottom one).
type LayerSpec struct {
	Digest    string
	Size      int64
	MediaType string
	ChainID   string
	Parent    string
}

// ApplyLayer unpacks a layer blob that is already in the content store
// onto the snapshot of the layer below it and commits the result under its
// chainID, as containerd's own unpack does, so a later unpack of the image
// finds it and skips it. Everything is created under lease: it lives until
// the image referencing it is registered, or the lease ends.
//
// The snapshot is committed only when what containerd unpacked matches
// the chainID (its uncompressed digest, chained onto the parent's): a
// wrong snapshot under that name would break every image using the layer.
// applied is false when the snapshot was already there. errParentMissing
// when the layer below isn't unpacked yet.
func (s *ContainerdStore) ApplyLayer(ctx context.Context, lease string, l LayerSpec) (applied bool, err error) {
	ctx = leases.WithLease(s.ns(ctx), lease)
	sn := s.snapshotterSvc()
	if _, err := sn.Stat(ctx, l.ChainID); err == nil {
		return false, nil
	} else if !errdefs.IsNotFound(err) {
		return false, err
	}
	key := "angryduck-unpack-" + randomSuffix()
	mounts, err := sn.Prepare(ctx, key, l.Parent)
	if err != nil {
		if errdefs.IsNotFound(err) {
			return false, errParentMissing
		}
		return false, fmt.Errorf("preparing a snapshot on %q: %w", l.Parent, err)
	}
	defer s.invalidate()
	committed := false
	defer func() {
		if !committed {
			removeQuietly(ctx, sn, key)
		}
	}()
	desc := ocispec.Descriptor{MediaType: l.MediaType, Digest: digest.Digest(l.Digest), Size: l.Size}
	unpacking := time.Now()
	diffID, err := s.client.DiffService().Apply(ctx, desc, mounts)
	if err != nil {
		return false, fmt.Errorf("unpacking %s: %w", l.Digest, err)
	}
	if got := chainOf(l.Parent, diffID.Digest.String()); got != l.ChainID {
		return false, fmt.Errorf("%s unpacks to chainID %s, the image says %s", l.Digest, got, l.ChainID)
	}
	observeUnpack(unpackLanded, l, time.Since(unpacking))
	committing := time.Now()
	if err := sn.Commit(ctx, l.ChainID, key); err != nil {
		if errdefs.IsAlreadyExists(err) {
			return false, nil // unpacked meanwhile (a pull, a finalize): theirs is as good
		}
		return false, fmt.Errorf("committing %s: %w", l.ChainID, err)
	}
	observeLayerCommit(commitInPlace, committing)
	committed = true
	// What containerd's unpack records too: the blob's uncompressed digest.
	_, _ = s.client.ContentStore().Update(ctx, content.Info{Digest: desc.Digest,
		Labels: map[string]string{uncompressedLabel: diffID.Digest.String()}}, "labels."+uncompressedLabel)
	return true, nil
}

const uncompressedLabel = "containerd.io/uncompressed"

// chainOf is a layer's chainID from the chainID below it and its own
// uncompressed digest.
func chainOf(parent, diffID string) string {
	if parent == "" {
		return diffID
	}
	return digest.FromString(parent + " " + diffID).String()
}

// Unpin removes the GC pin ApplySnapshot set.
func (s *ContainerdStore) Unpin(ctx context.Context, chainID string) error {
	_, err := s.snapshotterSvc().Update(s.ns(ctx), snapshots.Info{Name: chainID, Labels: map[string]string{gcRootLabel: ""}}, "labels."+gcRootLabel)
	return err
}

// RemoveSnapshot deletes a snapshot by key.
func (s *ContainerdStore) RemoveSnapshot(ctx context.Context, key string) error {
	defer s.invalidate()
	return s.snapshotterSvc().Remove(s.ns(ctx), key)
}

// removeQuietly is best-effort cleanup, on its own context so it still
// runs when the caller's was cancelled.
func removeQuietly(ctx context.Context, sn snapshots.Snapshotter, key string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	_ = sn.Remove(ctx, key)
}

func randomSuffix() string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// --- spread: single blobs held by a lease ---
//
// A spread lands an image blob by blob, long before any image references
// them, so each job's blobs are held by a containerd lease. The lease
// expires on its own: a job abandoned by a crash or a restart frees its
// blobs without anyone cleaning up. A finished job deletes its lease once
// the imported image references the blobs.

// CreateLease makes sure lease id exists, expiring ttl from now.
func (s *ContainerdStore) CreateLease(ctx context.Context, id string, ttl time.Duration) error {
	_, err := s.client.LeasesService().Create(s.ns(ctx), leases.WithID(id), leases.WithExpiration(ttl))
	if errdefs.IsAlreadyExists(err) {
		return nil
	}
	return err
}

// MoveLease creates lease to (expiring ttl from now), moves every resource
// of lease from to it, and deletes from. It keeps a long job's blobs held
// past the first lease's expiry.
func (s *ContainerdStore) MoveLease(ctx context.Context, from, to string, ttl time.Duration) error {
	ctx = s.ns(ctx)
	lm := s.client.LeasesService()
	if _, err := lm.Create(ctx, leases.WithID(to), leases.WithExpiration(ttl)); err != nil && !errdefs.IsAlreadyExists(err) {
		return err
	}
	res, err := lm.ListResources(ctx, leases.Lease{ID: from})
	if err != nil && !errdefs.IsNotFound(err) {
		return err
	}
	for _, r := range res {
		if err := lm.AddResource(ctx, leases.Lease{ID: to}, r); err != nil && !errdefs.IsNotFound(err) {
			return err
		}
	}
	return s.DeleteLease(ctx, from)
}

// DeleteLease deletes lease id; containerd's GC then frees whatever
// nothing else references. A lease already gone is not an error.
func (s *ContainerdStore) DeleteLease(ctx context.Context, id string) error {
	err := s.client.LeasesService().Delete(s.ns(ctx), leases.Lease{ID: id})
	if errdefs.IsNotFound(err) {
		return nil
	}
	return err
}

// WriteBlob streams exactly size bytes from r into the content store as
// dgst, held by lease, and returns the bytes read. containerd checks the
// digest and size at commit, so a wrong or truncated stream never lands.
// ref names the ingest; a leftover ingest under the same ref (a crash
// mid-transfer) is restarted from zero, and a failed write is aborted
// right away, so partial data never stays on disk.
func (s *ContainerdStore) WriteBlob(ctx context.Context, lease, ref, dgst string, size int64, r io.Reader) (int64, error) {
	res, err := s.WriteBlobFrom(ctx, lease, ref, dgst, size, fromStart(r), nil)
	return res.Received, err
}

// BlobSource opens a blob's source from byte off. It returns the body and
// the offset it really starts at: off, or 0 for a source that can only
// send the whole blob.
type BlobSource func(off int64) (body io.ReadCloser, start int64, err error)

// fromStart is the BlobSource of a reader that holds the whole blob.
func fromStart(r io.Reader) BlobSource {
	return func(int64) (io.ReadCloser, int64, error) { return io.NopCloser(r), 0, nil }
}

// WriteResult says what one WriteBlobFrom did with the bytes.
type WriteResult struct {
	Received int64 // read from the source by this call
	Resumed  int64 // already in the write under ref, kept from an earlier one
	Dropped  int64 // were in the write under ref, dropped: the source could only start at 0
	Kept     bool  // failed, and the write stays under ref (Resumed+Received bytes) for the next one
	Present  bool  // containerd had every byte already (see commitPresent): committed, no source read
}

// ResumingStore writes a blob continuing an interrupted write.
// ContainerdStore has it.
type ResumingStore interface {
	WriteBlobFrom(ctx context.Context, lease, ref, dgst string, size int64, open BlobSource, keep func(error) bool) (WriteResult, error)
}

// WriteBlobFrom is WriteBlob for a write that may continue an earlier,
// interrupted one under ref: containerd says how far that one got, open is
// asked for the rest from there, and the bytes go on after it. containerd
// still checks the whole blob's digest at commit. When the write fails
// before the commit, keep (nil: never) is asked whether to leave it under
// ref for the next write to continue; a write containerd rejects (wrong
// size or digest) is always aborted.
func (s *ContainerdStore) WriteBlobFrom(ctx context.Context, lease, ref, dgst string, size int64, open BlobSource, keep func(error) bool) (res WriteResult, err error) {
	d, err := digest.Parse(dgst)
	if err != nil {
		return res, err
	}
	if s.directWrites && size >= directMin {
		return s.writeDirect(ctx, lease, ref, d, size, open, keep, writeObserverFrom(ctx))
	}
	ctx = leases.WithLease(s.ns(ctx), lease)
	cs := s.client.ContentStore()
	hold := func() error {
		err := s.client.LeasesService().AddResource(ctx, leases.Lease{ID: lease}, leases.Resource{ID: dgst, Type: "content"})
		if err == nil || errdefs.IsAlreadyExists(err) {
			return nil
		}
		return err
	}
	cw, err := content.OpenWriter(ctx, cs, content.WithRef(ref), content.WithDescriptor(ocispec.Descriptor{Digest: d, Size: size}))
	if errdefs.IsAlreadyExists(err) {
		return res, hold() // committed meanwhile, by us or anyone: just hold it
	}
	if err != nil {
		return res, err
	}
	defer s.invalidate()
	abort := func() {
		cw.Close()
		actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		_ = cs.Abort(actx, ref)
		cancel()
	}
	var off int64
	if st, err := cw.Status(); err == nil && st.Offset > 0 && st.Offset <= size {
		off = st.Offset
	}
	if off == size {
		return res, s.commitPresent(ctx, cw, lease, d, size, "api", func() {
			actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			_ = cs.Abort(actx, ref)
			cancel()
		}, &res)
	}
	body, start, err := open(off)
	if err != nil {
		if off == 0 || keep == nil || !keep(err) {
			abort()
		} else {
			cw.Close() // the ingest stays, under the lease
			res.Kept = true
		}
		return res, err
	}
	defer body.Close()
	if start != off {
		res.Dropped = off
		off = 0
	}
	if st, err := cw.Status(); err == nil && st.Offset > off {
		if err := cw.Truncate(0); err != nil {
			abort()
			return res, err
		}
	}
	res.Resumed = off
	// Every Write is one synchronous round trip to containerd: batch them
	// at 1 MiB, the same as snapshot staging.
	var sink io.Writer = cw
	if obs := writeObserverFrom(ctx); obs != nil {
		obs.opened(off)
		sink = &observedWriter{w: cw, obs: obs, total: off}
	}
	bw, bwDone := chunkWriter(sink)
	n, err := io.Copy(bw, io.LimitReader(body, size-off+1))
	if err == nil {
		err = bw.Flush()
	}
	bwDone()
	res.Received = n
	total := off + n
	if err == nil && total != size {
		err = fmt.Errorf("got %d bytes, want %d", total, size)
	}
	if err != nil {
		// Through the API, containerd has what it acknowledged: a resume
		// asks it how far that is.
		if total <= size && total > 0 && keep != nil && keep(err) {
			if st, serr := cw.Status(); serr == nil && st.Offset >= off {
				res.Received = st.Offset - off // bytes still buffered here never reached it
			}
			cw.Close()
			res.Kept = true
			return res, err
		}
		abort()
		return res, err
	}
	committing := time.Now()
	if err := cw.Commit(ctx, size, d); err != nil && !errdefs.IsAlreadyExists(err) {
		abort()
		return res, err
	}
	observeBlobCommit("api", size, committing)
	cw.Close()
	return res, hold()
}
