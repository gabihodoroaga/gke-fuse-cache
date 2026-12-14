package client

import (
	"hash/fnv"
	"sort"
	"strings"
	"sync"

	cachev1 "github.com/gabihodoroaga/gke-fuse-cache/api/proto/v1"
)

type mirrorRecord struct {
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
	Seq           uint64
	Synthesized   bool
}

func recordFromProto(e *cachev1.MetaEntry) mirrorRecord {
	return mirrorRecord{
		Mount:         e.Mount,
		Path:          e.Path,
		Ino:           e.Ino,
		Size:          e.Size,
		Mode:          e.Mode,
		MtimeNs:       e.MtimeNs,
		IsDir:         e.IsDir,
		IsSymlink:     e.IsSymlink,
		SymlinkTarget: e.SymlinkTarget,
		Version:       e.Version,
	}
}

func (r mirrorRecord) ToProto() *cachev1.MetaEntry {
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

type mirrorTree struct {
	entries    map[string]mirrorRecord
	children   map[string]map[string]struct{}
	removedSeq map[string]uint64
}

func newMirrorTree() *mirrorTree {
	return &mirrorTree{
		entries:    make(map[string]mirrorRecord),
		children:   make(map[string]map[string]struct{}),
		removedSeq: make(map[string]uint64),
	}
}

func syntheticDirIno(mount, relPath string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(mount))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(relPath))
	ino := (h.Sum64() & ((uint64(1) << 62) - 1)) | (uint64(1) << 62)
	if ino <= 1 {
		ino = (uint64(1) << 62) + 2
	}
	return ino
}

func (t *mirrorTree) recordRemovedSeq(relPath string, seq uint64) {
	if seq == 0 {
		return
	}
	if prev, ok := t.removedSeq[relPath]; !ok || seq > prev {
		t.removedSeq[relPath] = seq
	}
	if len(t.removedSeq) > 16384 {
		cutoff := uint64(0)
		if seq > 8192 {
			cutoff = seq - 8192
		}
		for p, s := range t.removedSeq {
			if s <= cutoff {
				delete(t.removedSeq, p)
			}
		}
	}
}

// ensureAncestorsLocked walks all ancestor directories of relPath top-down and
// synthesizes any missing directory records in-place so no orphaned subtrees
// are created if events arrive out of order. Returns false only when an existing
// non-stale ancestor is not a directory.
func (t *mirrorTree) ensureAncestorsLocked(mount, relPath string, mtimeNs int64, seq uint64) (repaired []string, ok bool) {
	if relPath == "" {
		return nil, true
	}
	parts := strings.Split(relPath, "/")
	if len(parts) <= 1 {
		return nil, true
	}

	cur := ""
	for i := 0; i < len(parts)-1; i++ {
		name := parts[i]
		parent := cur
		cur = joinRelPath(parent, name)

		ancRec, exists := t.entries[cur]
		if exists {
			if !ancRec.IsDir {
				if seq == 0 || ancRec.Seq >= seq {
					return nil, false
				}
			} else {
				continue
			}
		}

		ino := syntheticDirIno(mount, cur)
		t.entries[cur] = mirrorRecord{
			Mount:       mount,
			Path:        cur,
			Ino:         ino,
			Size:        4096,
			Mode:        0o040755,
			MtimeNs:     mtimeNs,
			IsDir:       true,
			Synthesized: true,
		}
		t.addChild(parent, name)
		if _, hasSet := t.children[cur]; !hasSet {
			t.children[cur] = make(map[string]struct{})
		}
		repaired = append(repaired, cur)
	}
	return repaired, true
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

func (t *mirrorTree) addChild(parent, base string) {
	set, ok := t.children[parent]
	if !ok {
		set = make(map[string]struct{})
		t.children[parent] = set
	}
	set[base] = struct{}{}
}

func (t *mirrorTree) removeChild(parent, base string) {
	set, ok := t.children[parent]
	if !ok {
		return
	}
	delete(set, base)
	if len(set) == 0 && parent != "" {
		delete(t.children, parent)
	}
}

// MetaMirror pins the full metadata tree for all configured mounts in RAM so
// lookup/getattr/readdir complete in microseconds without network hops.
type MetaMirror struct {
	mu     sync.RWMutex
	mounts map[string]*mirrorTree
}

// NewMetaMirror initializes a MetaMirror for the given export names.
func NewMetaMirror(exports []string) *MetaMirror {
	m := make(map[string]*mirrorTree, len(exports))
	for _, exp := range exports {
		m[exp] = newMirrorTree()
	}
	return &MetaMirror{mounts: m}
}

// Get returns a fresh MetaEntry copy if present.
func (m *MetaMirror) Get(mount, relPath string) (*cachev1.MetaEntry, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	tree, ok := m.mounts[mount]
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
func (m *MetaMirror) ListChildren(mount, dirRelPath string) ([]*cachev1.MetaEntry, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	tree, ok := m.mounts[mount]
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

// ReplaceSnapshot atomically replaces the metadata trees for the specified mounts.
func (m *MetaMirror) ReplaceSnapshot(mounts []string, entries []*cachev1.MetaEntry) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, exp := range mounts {
		m.mounts[exp] = newMirrorTree()
	}
	for _, e := range entries {
		if e == nil {
			continue
		}
		tree, ok := m.mounts[e.Mount]
		if !ok {
			continue
		}
		rec := recordFromProto(e)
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

// Upsert inserts or updates a single metadata entry. It synthesizes any missing
// ancestor directories in-place and returns false if a non-directory blocks the
// ancestor path.
func (m *MetaMirror) Upsert(e *cachev1.MetaEntry) bool {
	applied, _ := m.UpsertAtSeq(e, 0)
	return applied || e == nil
}

// UpsertAtSeq inserts or updates a single metadata entry guarded by seq.
// Returns applied=false if a newer seq already touched e.Path or an ancestor is
// a non-directory. Any missing ancestor directories are synthesized in-place and
// returned in repairedAncestors.
func (m *MetaMirror) UpsertAtSeq(e *cachev1.MetaEntry, seq uint64) (applied bool, repairedAncestors []string) {
	if e == nil {
		return false, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	tree, ok := m.mounts[e.Mount]
	if !ok {
		return false, nil
	}
	if seq > 0 {
		if existing, exists := tree.entries[e.Path]; exists && existing.Seq > seq {
			return false, nil
		}
		if remSeq, wasRemoved := tree.removedSeq[e.Path]; wasRemoved && remSeq > seq {
			return false, nil
		}
	}

	rec := recordFromProto(e)
	rec.Seq = seq
	var parent, base string
	if rec.Path != "" {
		var ancOK bool
		repairedAncestors, ancOK = tree.ensureAncestorsLocked(e.Mount, rec.Path, rec.MtimeNs, seq)
		if !ancOK {
			return false, nil
		}
		parent, base = splitRelPath(rec.Path)
	}

	// Preserve existing directory children if we are updating an existing/synthesized dir.
	tree.entries[rec.Path] = rec
	delete(tree.removedSeq, rec.Path)
	if rec.Path != "" {
		tree.addChild(parent, base)
	}
	if rec.IsDir {
		if _, exists := tree.children[rec.Path]; !exists {
			tree.children[rec.Path] = make(map[string]struct{})
		}
	}
	return true, repairedAncestors
}

// Remove deletes a single metadata entry.
func (m *MetaMirror) Remove(mount, relPath string) {
	_ = m.RemoveAtSeq(mount, relPath, 0)
}

// RemoveAtSeq deletes a single metadata entry if no newer seq has already
// created/updated it, cleaning up any lingering children when removing a dir.
func (m *MetaMirror) RemoveAtSeq(mount, relPath string, seq uint64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	tree, ok := m.mounts[mount]
	if !ok {
		return false
	}
	if seq > 0 {
		if existing, exists := tree.entries[relPath]; exists && existing.Seq > seq {
			return false
		}
		if remSeq, wasRemoved := tree.removedSeq[relPath]; wasRemoved && remSeq > seq {
			return false
		}
	}

	// Recursively clean up any lingering descendants if relPath was a directory.
	if childSet, hasChildren := tree.children[relPath]; hasChildren && len(childSet) > 0 {
		stack := []string{relPath}
		for len(stack) > 0 {
			cur := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if set, ok := tree.children[cur]; ok {
				for base := range set {
					childPath := joinRelPath(cur, base)
					if rec, exists := tree.entries[childPath]; exists && rec.IsDir {
						stack = append(stack, childPath)
					}
					delete(tree.entries, childPath)
					tree.recordRemovedSeq(childPath, seq)
				}
				delete(tree.children, cur)
			}
		}
	}

	delete(tree.entries, relPath)
	delete(tree.children, relPath)
	tree.recordRemovedSeq(relPath, seq)
	if relPath != "" {
		parent, base := splitRelPath(relPath)
		tree.removeChild(parent, base)
	}
	return true
}

// Rename atomically updates a file or directory subtree from oldPath to newPath,
// returning all affected paths for kernel cache invalidation.
func (m *MetaMirror) Rename(mount, oldPath, newPath string, updatedRoot *cachev1.MetaEntry) ([]string, bool) {
	affected, _ := m.RenameAtSeq(mount, oldPath, newPath, updatedRoot, 0)
	return affected, true
}

// RenameAtSeq atomically updates a file or directory subtree from oldPath to
// newPath guarded by seq, synthesizing missing destination ancestors if needed.
func (m *MetaMirror) RenameAtSeq(mount, oldPath, newPath string, updatedRoot *cachev1.MetaEntry, seq uint64) (affected []string, repairedAncestors []string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	tree, ok := m.mounts[mount]
	if !ok || updatedRoot == nil {
		return nil, nil
	}
	if seq > 0 {
		if existing, exists := tree.entries[newPath]; exists && existing.Seq > seq {
			return nil, nil
		}
	}

	if oldPath != newPath && newPath != "" {
		var ancOK bool
		repairedAncestors, ancOK = tree.ensureAncestorsLocked(mount, newPath, updatedRoot.MtimeNs, seq)
		if !ancOK {
			return nil, nil
		}
	}

	affected = append(affected, repairedAncestors...)
	affected = append(affected, oldPath)
	if newPath != oldPath {
		affected = append(affected, newPath)
	}

	if oldPath != newPath {
		if _, exists := tree.entries[newPath]; exists {
			delete(tree.entries, newPath)
			delete(tree.children, newPath)
			if newPath != "" {
				np, nb := splitRelPath(newPath)
				tree.removeChild(np, nb)
			}
		}
		op, ob := splitRelPath(oldPath)
		tree.removeChild(op, ob)
		np, nb := splitRelPath(newPath)
		tree.addChild(np, nb)
		tree.recordRemovedSeq(oldPath, seq)
	}

	rec := recordFromProto(updatedRoot)
	rec.Path = newPath
	rec.Seq = seq
	delete(tree.removedSeq, newPath)

	if !rec.IsDir {
		if oldPath != newPath {
			delete(tree.entries, oldPath)
		}
		tree.entries[newPath] = rec
		return affected, repairedAncestors
	}

	if oldPath != newPath {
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
					if childRec, ok := tree.entries[childPath]; ok && childRec.IsDir {
						stack = append(stack, childPath)
					}
				}
			}
		}

		movedEntries := make(map[string]mirrorRecord, len(descPaths))
		for _, oldDesc := range descPaths {
			affected = append(affected, oldDesc)
			childRec, exists := tree.entries[oldDesc]
			if !exists {
				continue
			}
			delete(tree.entries, oldDesc)
			tree.recordRemovedSeq(oldDesc, seq)
			suffix := strings.TrimPrefix(oldDesc, oldPath)
			newDesc := newPath + suffix
			childRec.Path = newDesc
			if seq > childRec.Seq {
				childRec.Seq = seq
			}
			delete(tree.removedSeq, newDesc)
			movedEntries[newDesc] = childRec
		}
		for newDesc, childRec := range movedEntries {
			tree.entries[newDesc] = childRec
		}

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

	tree.entries[newPath] = rec
	if _, exists := tree.children[newPath]; !exists {
		tree.children[newPath] = make(map[string]struct{})
	}
	return affected, repairedAncestors
}

// ApplyEvent updates the MetaMirror for a single InvalidationEvent and returns
// the list of affected paths (including any synthesized ancestors) and any
// repaired ancestor paths that triggered background reconciliation.
func (m *MetaMirror) ApplyEvent(ev *cachev1.InvalidationEvent) (affected []string, repairedAncestors []string) {
	if ev == nil {
		return nil, nil
	}
	switch ev.Kind {
	case cachev1.InvalidationKind_INVALIDATION_KIND_PUT,
		cachev1.InvalidationKind_INVALIDATION_KIND_CREATE,
		cachev1.InvalidationKind_INVALIDATION_KIND_MKDIR,
		cachev1.InvalidationKind_INVALIDATION_KIND_SETATTR,
		cachev1.InvalidationKind_INVALIDATION_KIND_TRUNCATE,
		cachev1.InvalidationKind_INVALIDATION_KIND_SYMLINK:
		applied, repaired := m.UpsertAtSeq(ev.Entry, ev.Seq)
		if !applied && len(repaired) == 0 {
			return nil, nil
		}
		out := make([]string, 0, len(repaired)+1)
		out = append(out, repaired...)
		out = append(out, ev.Path)
		return out, repaired
	case cachev1.InvalidationKind_INVALIDATION_KIND_UNLINK,
		cachev1.InvalidationKind_INVALIDATION_KIND_RMDIR:
		if m.RemoveAtSeq(ev.Mount, ev.Path, ev.Seq) {
			return []string{ev.Path}, nil
		}
		return nil, nil
	case cachev1.InvalidationKind_INVALIDATION_KIND_RENAME_FILE,
		cachev1.InvalidationKind_INVALIDATION_KIND_RENAME_DIR:
		return m.RenameAtSeq(ev.Mount, ev.Path, ev.NewPath, ev.Entry, ev.Seq)
	default:
		return nil, nil
	}
}

// HasSynthesizedEntries reports whether any mount currently holds a placeholder
// synthesized directory entry awaiting authoritative snapshot reconciliation.
func (m *MetaMirror) HasSynthesizedEntries() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, tree := range m.mounts {
		for _, rec := range tree.entries {
			if rec.Synthesized {
				return true
			}
		}
	}
	return false
}

// MergeSnapshot non-destructively reconciles the mirror against an authoritative
// snapshot at snapSeq without clobbering entries already updated at Seq > snapSeq.
// Returns repaired/changed paths per mount for targeted kernel invalidation.
func (m *MetaMirror) MergeSnapshot(mounts []string, snapSeq uint64, entries []*cachev1.MetaEntry) map[string][]string {
	m.mu.Lock()
	defer m.mu.Unlock()

	snapByMount := make(map[string]map[string]mirrorRecord, len(mounts))
	for _, exp := range mounts {
		snapByMount[exp] = make(map[string]mirrorRecord)
	}
	for _, e := range entries {
		if e == nil {
			continue
		}
		if mm, ok := snapByMount[e.Mount]; ok {
			rec := recordFromProto(e)
			rec.Seq = snapSeq
			mm[rec.Path] = rec
		}
	}

	changed := make(map[string][]string)
	for _, exp := range mounts {
		tree, ok := m.mounts[exp]
		if !ok {
			continue
		}
		snapMap := snapByMount[exp]

		// 1. Insert missing entries or replace synthesized/older records.
		for p, sRec := range snapMap {
			cur, exists := tree.entries[p]
			if exists && !cur.Synthesized && cur.Seq > snapSeq {
				continue
			}
			if remSeq, wasRemoved := tree.removedSeq[p]; wasRemoved && remSeq > snapSeq {
				continue
			}
			if !exists || cur.Synthesized || cur.Ino != sRec.Ino || cur.Version != sRec.Version || cur.Size != sRec.Size {
				changed[exp] = append(changed[exp], p)
			}
			tree.entries[p] = sRec
			if p != "" {
				parent, base := splitRelPath(p)
				tree.addChild(parent, base)
			}
			if sRec.IsDir {
				if _, hasSet := tree.children[p]; !hasSet {
					tree.children[p] = make(map[string]struct{})
				}
			}
		}

		// 2. Remove stale/synthesized entries absent from the snapshot unless
		// they were created/updated at Seq > snapSeq.
		for p, cur := range tree.entries {
			if _, inSnap := snapMap[p]; inSnap {
				continue
			}
			if !cur.Synthesized && cur.Seq > snapSeq {
				continue
			}
			delete(tree.entries, p)
			delete(tree.children, p)
			if p != "" {
				parent, base := splitRelPath(p)
				tree.removeChild(parent, base)
			}
			changed[exp] = append(changed[exp], p)
		}
	}
	return changed
}
