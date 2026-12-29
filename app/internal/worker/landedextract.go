package worker

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/containerd/containerd/leases"
)

// Landed layers the worker doesn't unpack itself (zstd, whose decoder
// would cost it memory) side by side, on a containerd that can't commit
// onto a parent (before 2.2): containerd unpacks each into a snapshot of
// its own, as in parallelunpack.go, and the worker attaches it onto the
// layer below by moving its files (attach.go). That takes what stream
// unpacking takes (containerd's snapshots mounted writable), so it runs
// only with it on.
//
// The attach needs to know which directories the layer only implies, and
// whether it has an entry for its root directory. The worker reads that
// from the tar when it unpacks a layer; here containerd read the tar. But
// its unpack leaves the answer in the files: a directory the layer lists
// gets the entry's modification time, set last, and one it only implies
// keeps the time its last entry was written, during the unpack, with
// nanoseconds. Image builders write times in whole seconds, before the
// unpack: both must fail for a listed directory to be taken for an implied
// one, which would then only matter if it has other owners than below.

// LandedLayerExtractor has containerd unpack a landed layer on its own, for
// the worker to attach. ContainerdStore has it.
type LandedLayerExtractor interface {
	ExtractLanded(ctx context.Context, lease string, l LayerSpec) (ExtractedLayer, error)
}

// errCoarseTimes: the snapshots' filesystem keeps whole seconds only.
var errCoarseTimes = errors.New("containerd's snapshots are on a filesystem without sub-second times")

// CanExtractLanded reports whether ExtractLanded works here: stream
// unpacking on, and a filesystem that keeps nanoseconds (EnableStreamUnpack
// looked at the directory it created).
func (s *ContainerdStore) CanExtractLanded() error {
	if !s.streamUnpack {
		return errStreamUnpackUnsupported
	}
	if !s.fineTimes {
		return errCoarseTimes
	}
	return nil
}

// ExtractLanded has containerd unpack a landed layer into a snapshot of its
// own; CommitExtracted attaches it once the layer below is there.
func (s *ContainerdStore) ExtractLanded(ctx context.Context, lease string, l LayerSpec) (ExtractedLayer, error) {
	if err := s.CanExtractLanded(); err != nil {
		return ExtractedLayer{}, err
	}
	// Files get the kernel's coarse clock, up to a tick behind this one.
	began := time.Now().Add(-time.Second)
	x, err := s.extractAlone(ctx, lease, l)
	if err != nil || x.Present {
		return x, err
	}
	ctx = leases.WithLease(s.ns(ctx), lease)
	sn := s.snapshotterSvc()
	mounts, err := sn.Mounts(ctx, x.Key)
	if err == nil {
		var root string
		if root, _, err = writableRoot(mounts); err == nil {
			x.Implied, x.RootEntry, err = impliedIn(root, began)
		}
	}
	if err != nil {
		removeQuietly(ctx, sn, x.Key)
		return ExtractedLayer{}, err
	}
	x.ByWorker = true
	return x, nil
}

// impliedIn returns the directories under root that containerd created on
// the way to a layer's entries, parents first, for a layer unpacked since
// began, and whether the layer had an entry for root itself (see above).
func impliedIn(root string, began time.Time) (implied []string, rootEntry bool, err error) {
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			return nil
		}
		fi, err := d.Info()
		if err != nil {
			return err
		}
		written := fineTime(fi) && !fi.ModTime().Before(began)
		if path == root {
			rootEntry = !written
			return nil
		}
		if written {
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			implied = append(implied, rel) // WalkDir: parents before children
		}
		return nil
	})
	return implied, rootEntry, err
}

// fineTime says fi's modification time isn't a whole second.
func fineTime(fi os.FileInfo) bool { return fi.ModTime().Nanosecond() != 0 }
