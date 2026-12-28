// Package features reads Angry Duck's feature switches once, in one place,
// and applies the rule that a feature is on only when every feature it
// belongs to is on: turning a parent off turns off everything beneath it,
// whatever the children are set to. Both binaries read the same ConfigMap,
// so they resolve the same tree.
//
// The tree (children indented):
//
//	GC_ENABLED                  image cleanup on each node
//	  GC_RETENTION_ENABLED      one retention copy of each image that went unused
//	  COMPANION_ENABLED         sidecar images of app pods kept on every node
//	SPREAD_ENABLED              blob-by-blob spreading
//	  SPREAD_STREAM_ENABLED     serving blobs still arriving
//	  SPREAD_RESUME_ENABLED     transfers going on from what a stopped one left
//	  SPREAD_BOTTOM_UP_ENABLED  each node gets its layers bottom first
//	  SPREAD_UNPACK_ENABLED     unpacking layers as they arrive
//	    SPREAD_UNPACK_STREAM_ENABLED    ... while their blobs still arrive (off by default: needs privileges)
//	    SPREAD_UNPACK_PARALLEL_ENABLED  ... side by side, where containerd supports it (2.2+)
//	PROPAGATE_ENABLED           whole-image propagation
//	RESCUE_ENABLED              rescue of pods stuck on pulls
//	MIRROR_ENABLED              the pull-only registry mirror
//	  MIRROR_RESOLVE_ENABLED    resolving tags, peers' copies when the registry can't
//	IMAGE_REPAIR_ENABLED        in-place repair of broken images
//	LAYER_INVENTORY_ENABLED     layer inventory reports
//	INVENTORY_EVENTS_ENABLED    following containerd's events
//	POD_PULL_METRICS_ENABLED    how long pods' image pulls took, from kubelet's events
//	RELEASES_ENABLED            how long releases took, from the preheat to the last new pod Ready
//
// A feature that is off starts nothing: no goroutine, no timer, no
// endpoint, no metric series of its own.
package features

import (
	"fmt"
	"strings"

	"angryduck/internal/config"
)

// Flags is the resolved set of switches.
type Flags struct {
	GC             bool
	GCRetention    bool
	Companion      bool
	Spread         bool
	SpreadStream   bool
	SpreadResume   bool
	SpreadBottomUp bool
	SpreadUnpack   bool
	// SpreadUnpackStream is the only switch off by default: it gives the
	// worker privileges over the node's images (docs/stream-unpack.md).
	SpreadUnpackStream bool
	// SpreadUnpackParallel takes effect only where containerd can commit
	// a snapshot onto a parent (2.2 and later).
	SpreadUnpackParallel bool
	Propagate            bool
	Rescue               bool
	Mirror               bool
	MirrorResolve        bool
	Repair               bool
	LayerInventory       bool
	InventoryEvents      bool
	PodPullMetrics       bool
	Releases             bool

	// Notes says which features are off only because a parent is, one
	// line each, for the startup log.
	Notes []string
}

// switchDef is one switch: its variable, default and parent.
type switchDef struct {
	env    string
	def    bool
	parent string // env of the parent, "" for a top-level feature
	set    func(*Flags, bool)
}

var tree = []switchDef{
	{"GC_ENABLED", true, "", func(f *Flags, v bool) { f.GC = v }},
	{"GC_RETENTION_ENABLED", true, "GC_ENABLED", func(f *Flags, v bool) { f.GCRetention = v }},
	{"COMPANION_ENABLED", true, "GC_ENABLED", func(f *Flags, v bool) { f.Companion = v }},
	{"SPREAD_ENABLED", true, "", func(f *Flags, v bool) { f.Spread = v }},
	{"SPREAD_STREAM_ENABLED", true, "SPREAD_ENABLED", func(f *Flags, v bool) { f.SpreadStream = v }},
	{"SPREAD_RESUME_ENABLED", true, "SPREAD_ENABLED", func(f *Flags, v bool) { f.SpreadResume = v }},
	{"SPREAD_BOTTOM_UP_ENABLED", true, "SPREAD_ENABLED", func(f *Flags, v bool) { f.SpreadBottomUp = v }},
	{"SPREAD_UNPACK_ENABLED", true, "SPREAD_ENABLED", func(f *Flags, v bool) { f.SpreadUnpack = v }},
	{"SPREAD_UNPACK_STREAM_ENABLED", false, "SPREAD_UNPACK_ENABLED", func(f *Flags, v bool) { f.SpreadUnpackStream = v }},
	{"SPREAD_UNPACK_PARALLEL_ENABLED", true, "SPREAD_UNPACK_ENABLED", func(f *Flags, v bool) { f.SpreadUnpackParallel = v }},
	{"PROPAGATE_ENABLED", true, "", func(f *Flags, v bool) { f.Propagate = v }},
	{"RESCUE_ENABLED", true, "", func(f *Flags, v bool) { f.Rescue = v }},
	{"MIRROR_ENABLED", true, "", func(f *Flags, v bool) { f.Mirror = v }},
	{"MIRROR_RESOLVE_ENABLED", true, "MIRROR_ENABLED", func(f *Flags, v bool) { f.MirrorResolve = v }},
	{"IMAGE_REPAIR_ENABLED", true, "", func(f *Flags, v bool) { f.Repair = v }},
	{"LAYER_INVENTORY_ENABLED", true, "", func(f *Flags, v bool) { f.LayerInventory = v }},
	{"INVENTORY_EVENTS_ENABLED", true, "", func(f *Flags, v bool) { f.InventoryEvents = v }},
	{"POD_PULL_METRICS_ENABLED", true, "", func(f *Flags, v bool) { f.PodPullMetrics = v }},
	{"RELEASES_ENABLED", true, "", func(f *Flags, v bool) { f.Releases = v }},
}

// Load reads every switch from the environment and resolves the tree.
func Load() Flags { return resolve(config.Bool) }

// resolve applies the tree to the values get returns. Parents come before
// their children in tree, so one pass is enough.
func resolve(get func(key string, def bool) bool) Flags {
	var f Flags
	on := make(map[string]bool, len(tree))
	for _, s := range tree {
		v := get(s.env, s.def)
		if v && s.parent != "" && !on[s.parent] {
			f.Notes = append(f.Notes, fmt.Sprintf("%s is off because %s=false", strings.TrimSuffix(s.env, "_ENABLED"), s.parent))
			v = false
		}
		on[s.env] = v
		s.set(&f, v)
	}
	return f
}

// String lists every switch as resolved, for the startup log.
func (f Flags) String() string {
	return fmt.Sprintf("gc=%t gc_retention=%t companion=%t spread=%t spread_stream=%t spread_resume=%t spread_bottom_up=%t spread_unpack=%t spread_unpack_stream=%t spread_unpack_parallel=%t propagate=%t rescue=%t mirror=%t mirror_resolve=%t repair=%t layer_inventory=%t inventory_events=%t pod_pull_metrics=%t releases=%t",
		f.GC, f.GCRetention, f.Companion, f.Spread, f.SpreadStream, f.SpreadResume, f.SpreadBottomUp, f.SpreadUnpack, f.SpreadUnpackStream, f.SpreadUnpackParallel, f.Propagate, f.Rescue, f.Mirror, f.MirrorResolve, f.Repair, f.LayerInventory, f.InventoryEvents, f.PodPullMetrics, f.Releases)
}
