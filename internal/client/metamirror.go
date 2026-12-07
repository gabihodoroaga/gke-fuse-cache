package client

import (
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
	entries  map[string]mirrorRecord
	children map[string]map[string]struct{}
}

func newMirrorTree() *mirrorTree {
	return &mirrorTree{
		entries:  make(map[string]mirrorRecord),
		children: make(map[string]map[string]struct{}),
	}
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

// Upsert inserts or updates a single metadata entry. It returns false if the
// entry's non-empty parent directory is missing from the mirror (indicating
// missed events and requiring a full resync).
func (m *MetaMirror) Upsert(e *cachev1.MetaEntry) bool {
	if e == nil {
		return true
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	tree, ok := m.mounts[e.Mount]
	if !ok {
		return true
	}
	rec := recordFromProto(e)
	var parent, base string
	if rec.Path != "" {
		parent, base = splitRelPath(rec.Path)
		if parent != "" {
			parentRec, exists := tree.entries[parent]
			if !exists || !parentRec.IsDir {
				return false
			}
		}
	}
	tree.entries[rec.Path] = rec
	if rec.Path != "" {
		tree.addChild(parent, base)
	}
	if rec.IsDir {
		if _, exists := tree.children[rec.Path]; !exists {
			tree.children[rec.Path] = make(map[string]struct{})
		}
	}
	return true
}

// Remove deletes a single metadata entry.
func (m *MetaMirror) Remove(mount, relPath string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	tree, ok := m.mounts[mount]
	if !ok {
		return
	}
	delete(tree.entries, relPath)
	delete(tree.children, relPath)
	if relPath != "" {
		parent, base := splitRelPath(relPath)
		tree.removeChild(parent, base)
	}
}

// Rename atomically updates a file or directory subtree from oldPath to newPath,
// returning all affected paths for kernel cache invalidation and false if the
// source entry or destination parent directory is missing from the mirror.
func (m *MetaMirror) Rename(mount, oldPath, newPath string, updatedRoot *cachev1.MetaEntry) ([]string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	tree, ok := m.mounts[mount]
	if !ok || updatedRoot == nil {
		return nil, true
	}

	if oldPath != newPath {
		if _, exists := tree.entries[oldPath]; !exists {
			return nil, false
		}
		if np, _ := splitRelPath(newPath); np != "" {
			parentRec, exists := tree.entries[np]
			if !exists || !parentRec.IsDir {
				return nil, false
			}
		}
	}

	affected := []string{oldPath}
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
	}

	rec := recordFromProto(updatedRoot)
	rec.Path = newPath

	if !rec.IsDir {
		if oldPath != newPath {
			delete(tree.entries, oldPath)
		}
		tree.entries[newPath] = rec
		return affected, true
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
			suffix := strings.TrimPrefix(oldDesc, oldPath)
			newDesc := newPath + suffix
			childRec.Path = newDesc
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
	return affected, true
}

// ApplyEvent updates the MetaMirror for a single InvalidationEvent and returns
// the list of affected paths and whether the mirror remained consistent (false
// triggers a full resync).
func (m *MetaMirror) ApplyEvent(ev *cachev1.InvalidationEvent) ([]string, bool) {
	if ev == nil {
		return nil, true
	}
	switch ev.Kind {
	case cachev1.InvalidationKind_INVALIDATION_KIND_PUT,
		cachev1.InvalidationKind_INVALIDATION_KIND_CREATE,
		cachev1.InvalidationKind_INVALIDATION_KIND_MKDIR,
		cachev1.InvalidationKind_INVALIDATION_KIND_SETATTR,
		cachev1.InvalidationKind_INVALIDATION_KIND_TRUNCATE,
		cachev1.InvalidationKind_INVALIDATION_KIND_SYMLINK:
		if !m.Upsert(ev.Entry) {
			return nil, false
		}
		return []string{ev.Path}, true
	case cachev1.InvalidationKind_INVALIDATION_KIND_UNLINK,
		cachev1.InvalidationKind_INVALIDATION_KIND_RMDIR:
		m.Remove(ev.Mount, ev.Path)
		return []string{ev.Path}, true
	case cachev1.InvalidationKind_INVALIDATION_KIND_RENAME_FILE,
		cachev1.InvalidationKind_INVALIDATION_KIND_RENAME_DIR:
		return m.Rename(ev.Mount, ev.Path, ev.NewPath, ev.Entry)
	default:
		return nil, true
	}
}
