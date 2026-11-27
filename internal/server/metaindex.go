package server

import (
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	cachev1 "github.com/gabihodoroaga/gke-fuse-cache/api/proto/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var globalInoSeed atomic.Uint64

func nextInoBase() uint64 {
	now := uint64(time.Now().UnixNano()) & ((uint64(1) << 62) - 1)
	if now < 2 {
		now = 2
	}
	for {
		cur := globalInoSeed.Load()
		next := now
		if cur+(1<<20) > next {
			next = cur + (1 << 20)
		}
		if globalInoSeed.CompareAndSwap(cur, next) {
			return next
		}
	}
}

// MetaRecord is an immutable-by-value internal representation of a POSIX entry.
// Storing value structs avoids sharing mutable protobuf message pointers across
// concurrent callers.
type MetaRecord struct {
	Mount         string
	Path          string
	Ino           uint64
	Size          uint64
	Mode          uint32
	MtimeNs       int64
	IsDir         bool
	IsSymlink     bool
	SymlinkTarget string
	Version       uint64
}

// ToProto returns a fresh protobuf MetaEntry copy.
func (r MetaRecord) ToProto() *cachev1.MetaEntry {
	return &cachev1.MetaEntry{
		Mount:         r.Mount,
		Path:          r.Path,
		Ino:           r.Ino,
		Size:          r.Size,
		Mode:          r.Mode,
		MtimeNs:       r.MtimeNs,
		IsDir:         r.IsDir,
		IsSymlink:     r.IsSymlink,
		SymlinkTarget: r.SymlinkTarget,
		Version:       r.Version,
	}
}

type mountTree struct {
	entries  map[string]MetaRecord
	children map[string]map[string]struct{}
}

func newMountTree() *mountTree {
	return &mountTree{
		entries:  make(map[string]MetaRecord),
		children: make(map[string]map[string]struct{}),
	}
}

// MetaIndex maintains the authoritative in-memory metadata tree across all
// configured exports, along with monotonic seq and version counters.
type MetaIndex struct {
	mu          sync.RWMutex
	seq         uint64
	nextVersion uint64
	nextIno     uint64
	mounts      map[string]*mountTree
	exportOrder []string
	onEvent     func(*cachev1.InvalidationEvent)
}

// SetEventRecorder registers a callback invoked inside MetaIndex's write lock
// whenever a mutation produces an InvalidationEvent.
func (idx *MetaIndex) SetEventRecorder(fn func(*cachev1.InvalidationEvent)) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	idx.onEvent = fn
}

// NewMetaIndex creates a MetaIndex initialized for the given export names.
func NewMetaIndex(exports []string) *MetaIndex {
	order := make([]string, len(exports))
	copy(order, exports)
	sort.Strings(order)

	mounts := make(map[string]*mountTree, len(exports))
	for _, exp := range order {
		mounts[exp] = newMountTree()
	}

	return &MetaIndex{
		nextIno:     nextInoBase(),
		mounts:      mounts,
		exportOrder: order,
	}
}

func (idx *MetaIndex) allocInoLocked() uint64 {
	idx.nextIno++
	if idx.nextIno <= 1 || idx.nextIno == ^uint64(0) {
		idx.nextIno = 2
	}
	return idx.nextIno
}

func splitRelPath(rel string) (parent, base string) {
	if rel == "" {
		return "", ""
	}
	idx := strings.LastIndexByte(rel, '/')
	if idx < 0 {
		return "", rel
	}
	return rel[:idx], rel[idx+1:]
}

func joinRelPath(parent, base string) string {
	if parent == "" {
		return base
	}
	return parent + "/" + base
}

func (t *mountTree) addChild(parent, base string) {
	set, ok := t.children[parent]
	if !ok {
		set = make(map[string]struct{})
		t.children[parent] = set
	}
	set[base] = struct{}{}
}

func (t *mountTree) removeChild(parent, base string) {
	set, ok := t.children[parent]
	if !ok {
		return
	}
	delete(set, base)
	if len(set) == 0 && parent != "" {
		delete(t.children, parent)
	}
}

// LoadMount bulk-populates a mount tree at startup.
func (idx *MetaIndex) LoadMount(mount string, records []MetaRecord) {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	tree, ok := idx.mounts[mount]
	if !ok {
		tree = newMountTree()
		idx.mounts[mount] = tree
		idx.exportOrder = append(idx.exportOrder, mount)
		sort.Strings(idx.exportOrder)
	} else {
		tree.entries = make(map[string]MetaRecord, len(records))
		tree.children = make(map[string]map[string]struct{})
	}

	for _, rec := range records {
		rec.Mount = mount
		if rec.Path == "" {
			rec.Ino = 1
		} else {
			rec.Ino = idx.allocInoLocked()
		}
		if rec.Version == 0 {
			idx.nextVersion++
			rec.Version = idx.nextVersion
		} else if rec.Version > idx.nextVersion {
			idx.nextVersion = rec.Version
		}
		tree.entries[rec.Path] = rec
		if rec.Path != "" {
			parent, base := splitRelPath(rec.Path)
			tree.addChild(parent, base)
		}
		if rec.IsDir {
			if _, exists := tree.children[rec.Path]; !exists {
				tree.children[rec.Path] = make(map[string]struct{})
			}
		}
	}
}

// CurrentSeq returns the current monotonic mutation sequence number.
func (idx *MetaIndex) CurrentSeq() uint64 {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return idx.seq
}

// MountEntryCount returns the number of indexed entries for the given mount.
func (idx *MetaIndex) MountEntryCount(mount string) int {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	tree, ok := idx.mounts[mount]
	if !ok {
		return 0
	}
	return len(tree.entries)
}

// Get returns a fresh protobuf copy of the metadata entry if present.
func (idx *MetaIndex) Get(mount, relPath string) (*cachev1.MetaEntry, bool) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	tree, ok := idx.mounts[mount]
	if !ok {
		return nil, false
	}
	rec, ok := tree.entries[relPath]
	if !ok {
		return nil, false
	}
	return rec.ToProto(), true
}

// ListChildren returns all direct children of dirRelPath sorted by Path.
func (idx *MetaIndex) ListChildren(mount, dirRelPath string) ([]*cachev1.MetaEntry, bool) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	tree, ok := idx.mounts[mount]
	if !ok {
		return nil, false
	}
	dirRec, ok := tree.entries[dirRelPath]
	if !ok || !dirRec.IsDir {
		return nil, false
	}
	childSet := tree.children[dirRelPath]
	if len(childSet) == 0 {
		return nil, true
	}

	out := make([]*cachev1.MetaEntry, 0, len(childSet))
	for base := range childSet {
		childPath := joinRelPath(dirRelPath, base)
		if rec, exists := tree.entries[childPath]; exists {
			out = append(out, rec.ToProto())
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Path < out[j].Path
	})
	return out, true
}

// Snapshot returns the current seq and a sorted list of MetaEntry copies for
// the requested mounts (or all configured exports when mounts is empty).
func (idx *MetaIndex) Snapshot(mounts []string) (uint64, []*cachev1.MetaEntry, error) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	targetMounts := mounts
	if len(targetMounts) == 0 {
		targetMounts = idx.exportOrder
	} else {
		seen := make(map[string]struct{}, len(mounts))
		dedup := make([]string, 0, len(mounts))
		for _, m := range mounts {
			if _, ok := idx.mounts[m]; !ok {
				return 0, nil, status.Errorf(codes.NotFound, "unknown mount %q", m)
			}
			if _, dup := seen[m]; !dup {
				seen[m] = struct{}{}
				dedup = append(dedup, m)
			}
		}
		sort.Strings(dedup)
		targetMounts = dedup
	}

	total := 0
	for _, m := range targetMounts {
		total += len(idx.mounts[m].entries)
	}

	entries := make([]*cachev1.MetaEntry, 0, total)
	for _, m := range targetMounts {
		tree := idx.mounts[m]
		paths := make([]string, 0, len(tree.entries))
		for p := range tree.entries {
			paths = append(paths, p)
		}
		sort.Strings(paths)
		for _, p := range paths {
			entries = append(entries, tree.entries[p].ToProto())
		}
	}

	return idx.seq, entries, nil
}

// Upsert inserts or updates an entry, increments seq and version, and returns
// the updated MetaEntry and corresponding InvalidationEvent.
func (idx *MetaIndex) Upsert(mount string, rec MetaRecord, kind cachev1.InvalidationKind, originSessionID string) (*cachev1.MetaEntry, *cachev1.InvalidationEvent) {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	tree, ok := idx.mounts[mount]
	if !ok {
		return nil, nil
	}

	idx.seq++
	idx.nextVersion++
	rec.Mount = mount
	rec.Version = idx.nextVersion
	if rec.Path == "" {
		rec.Ino = 1
	} else if existing, exists := tree.entries[rec.Path]; exists && existing.IsDir == rec.IsDir && existing.IsSymlink == rec.IsSymlink && existing.Ino > 1 {
		rec.Ino = existing.Ino
	} else {
		rec.Ino = idx.allocInoLocked()
	}

	tree.entries[rec.Path] = rec
	if rec.Path != "" {
		parent, base := splitRelPath(rec.Path)
		tree.addChild(parent, base)
	}
	if rec.IsDir {
		if _, exists := tree.children[rec.Path]; !exists {
			tree.children[rec.Path] = make(map[string]struct{})
		}
	}

	entryProto := rec.ToProto()
	ev := &cachev1.InvalidationEvent{
		Seq:             idx.seq,
		Kind:            kind,
		Mount:           mount,
		Path:            rec.Path,
		Entry:           rec.ToProto(),
		OriginSessionId: originSessionID,
	}
	if idx.onEvent != nil {
		idx.onEvent(ev)
	}
	return entryProto, ev
}

// Remove deletes an entry from the index, increments seq, and returns the
// corresponding InvalidationEvent.
func (idx *MetaIndex) Remove(mount, relPath string, kind cachev1.InvalidationKind, originSessionID string) (*cachev1.InvalidationEvent, bool) {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	tree, ok := idx.mounts[mount]
	if !ok {
		return nil, false
	}
	if _, exists := tree.entries[relPath]; !exists {
		return nil, false
	}

	delete(tree.entries, relPath)
	delete(tree.children, relPath)
	if relPath != "" {
		parent, base := splitRelPath(relPath)
		tree.removeChild(parent, base)
	}

	idx.seq++
	ev := &cachev1.InvalidationEvent{
		Seq:             idx.seq,
		Kind:            kind,
		Mount:           mount,
		Path:            relPath,
		OriginSessionId: originSessionID,
	}
	if idx.onEvent != nil {
		idx.onEvent(ev)
	}
	return ev, true
}

// Rename atomically updates a file or directory subtree from oldPath to newPath.
// Directory renames walk only the children subtree (O(subtree_size)).
func (idx *MetaIndex) Rename(mount, oldPath, newPath string, updatedRoot MetaRecord, originSessionID string) (*cachev1.MetaEntry, *cachev1.InvalidationEvent, bool) {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	tree, ok := idx.mounts[mount]
	if !ok {
		return nil, nil, false
	}
	oldRec, exists := tree.entries[oldPath]
	if !exists {
		return nil, nil, false
	}

	_, replaced := tree.entries[newPath]
	if replaced && oldPath != newPath {
		delete(tree.entries, newPath)
		delete(tree.children, newPath)
		if newPath != "" {
			np, nb := splitRelPath(newPath)
			tree.removeChild(np, nb)
		}
	}

	if oldPath != newPath {
		op, ob := splitRelPath(oldPath)
		tree.removeChild(op, ob)
		np, nb := splitRelPath(newPath)
		tree.addChild(np, nb)
	}

	idx.seq++
	idx.nextVersion++
	updatedRoot.Mount = mount
	updatedRoot.Path = newPath
	updatedRoot.Version = idx.nextVersion
	if newPath == "" {
		updatedRoot.Ino = 1
	} else if oldRec.Ino > 1 {
		updatedRoot.Ino = oldRec.Ino
	} else {
		updatedRoot.Ino = idx.allocInoLocked()
	}

	var kind cachev1.InvalidationKind
	if !updatedRoot.IsDir {
		kind = cachev1.InvalidationKind_INVALIDATION_KIND_RENAME_FILE
		if oldPath != newPath {
			delete(tree.entries, oldPath)
		}
		tree.entries[newPath] = updatedRoot
	} else {
		kind = cachev1.InvalidationKind_INVALIDATION_KIND_RENAME_DIR
		if oldPath != newPath {
			// Collect all descendant paths and directory keys in the oldPath subtree.
			var descPaths []string
			var dirKeys []string
			stack := []string{oldPath}
			for len(stack) > 0 {
				curDir := stack[len(stack)-1]
				stack = stack[:len(stack)-1]
				if childSet, hasChildren := tree.children[curDir]; hasChildren {
					dirKeys = append(dirKeys, curDir)
					for base := range childSet {
						childPath := joinRelPath(curDir, base)
						descPaths = append(descPaths, childPath)
						if rec, ok := tree.entries[childPath]; ok && rec.IsDir {
							stack = append(stack, childPath)
						}
					}
				}
			}

			// Move descendant entries.
			movedEntries := make(map[string]MetaRecord, len(descPaths))
			for _, oldDesc := range descPaths {
				rec, exists := tree.entries[oldDesc]
				if !exists {
					continue
				}
				delete(tree.entries, oldDesc)
				suffix := strings.TrimPrefix(oldDesc, oldPath)
				newDesc := newPath + suffix
				idx.nextVersion++
				rec.Path = newDesc
				rec.Version = idx.nextVersion
				movedEntries[newDesc] = rec
			}
			for newDesc, rec := range movedEntries {
				tree.entries[newDesc] = rec
			}

			// Move children map keys.
			movedChildren := make(map[string]map[string]struct{}, len(dirKeys))
			for _, oldDirKey := range dirKeys {
				set := tree.children[oldDirKey]
				delete(tree.children, oldDirKey)
				suffix := strings.TrimPrefix(oldDirKey, oldPath)
				movedChildren[newPath+suffix] = set
			}
			for newDirKey, set := range movedChildren {
				tree.children[newDirKey] = set
			}

			delete(tree.entries, oldPath)
		}
		tree.entries[newPath] = updatedRoot
		if _, exists := tree.children[newPath]; !exists {
			tree.children[newPath] = make(map[string]struct{})
		}
	}

	entryProto := updatedRoot.ToProto()
	ev := &cachev1.InvalidationEvent{
		Seq:             idx.seq,
		Kind:            kind,
		Mount:           mount,
		Path:            oldPath,
		NewPath:         newPath,
		Entry:           updatedRoot.ToProto(),
		ReplacedTarget:  replaced,
		OriginSessionId: originSessionID,
	}
	if idx.onEvent != nil {
		idx.onEvent(ev)
	}
	return entryProto, ev, true
}
