package client

import (
	"container/list"
	"context"
	"strings"
	"sync"

	cachev1 "github.com/gabihodoroaga/gke-fuse-cache/api/proto/v1"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/metrics"
	"golang.org/x/sync/singleflight"
)

type cacheKey struct {
	Mount string
	Path  string
}

type lruEntry struct {
	key     cacheKey
	ino     uint64
	version uint64
	mtimeNs int64
	data    []byte // immutable once inserted
}

// EntryValidator is used during same-instance full resync to retain unchanged
// cached file bodies while evicting stale ones.
type EntryValidator struct {
	Ino     uint64
	Size    uint64
	MtimeNs int64
	Version uint64
}

// LoadResult is returned by DoSingleflight for coalesced cache misses.
type LoadResult struct {
	Data  []byte
	Entry *cachev1.MetaEntry
}

// LRUCache is a unified byte-budgeted LRU content cache shared across all mounts,
// paired with singleflight miss coalescing.
type LRUCache struct {
	mu        sync.Mutex
	maxBytes  int64
	usedBytes int64
	ll        *list.List
	items     map[cacheKey]*list.Element
	metrics   *metrics.ClientMetrics
	sf        singleflight.Group
}

// NewLRUCache creates a unified LRU cache bounded by maxBytes.
func NewLRUCache(maxBytes int64, m *metrics.ClientMetrics) *LRUCache {
	if maxBytes < 0 {
		maxBytes = 0
	}
	return &LRUCache{
		maxBytes: maxBytes,
		ll:       list.New(),
		items:    make(map[cacheKey]*list.Element),
		metrics:  m,
	}
}

// UsedBytes returns the total content bytes currently stored in the LRU.
func (c *LRUCache) UsedBytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.usedBytes
}

// Len returns the number of entries currently stored in the LRU.
func (c *LRUCache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.items)
}

func (c *LRUCache) updateGaugesLocked() {
	if c.metrics == nil {
		return
	}
	c.metrics.CacheUsedBytes.Set(float64(c.usedBytes))
	c.metrics.CacheEntries.Set(float64(len(c.items)))
}

func (c *LRUCache) removeElementLocked(elem *list.Element, countEviction bool) {
	ent := elem.Value.(*lruEntry)
	c.ll.Remove(elem)
	delete(c.items, ent.key)
	c.usedBytes -= int64(len(ent.data))
	if countEviction && c.metrics != nil {
		c.metrics.CacheEvictionsTotal.Inc()
	}
}

// Get returns the cached immutable byte slice for (mount, relPath) if present
// and matching expectedVersion (when expectedVersion != 0).
func (c *LRUCache) Get(mount, relPath string, expectedVersion uint64) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	k := cacheKey{Mount: mount, Path: relPath}
	elem, ok := c.items[k]
	if !ok {
		return nil, false
	}
	ent := elem.Value.(*lruEntry)
	if expectedVersion != 0 && ent.version != expectedVersion {
		c.removeElementLocked(elem, false)
		c.updateGaugesLocked()
		return nil, false
	}
	c.ll.MoveToFront(elem)
	return ent.data, true
}

// Put inserts or replaces an entry, evicting LRU items as needed to stay within maxBytes.
// Callers may mutate their slice after Put returns; Put stores an immutable copy.
func (c *LRUCache) Put(mount, relPath string, ino, version uint64, mtimeNs int64, data []byte) bool {
	buf := make([]byte, len(data))
	copy(buf, data)
	sz := int64(len(buf))

	c.mu.Lock()
	defer c.mu.Unlock()

	k := cacheKey{Mount: mount, Path: relPath}
	if old, ok := c.items[k]; ok {
		c.removeElementLocked(old, false)
	}

	if sz > c.maxBytes {
		c.updateGaugesLocked()
		return false
	}

	for c.usedBytes+sz > c.maxBytes && c.ll.Len() > 0 {
		back := c.ll.Back()
		c.removeElementLocked(back, true)
	}

	ent := &lruEntry{
		key:     k,
		ino:     ino,
		version: version,
		mtimeNs: mtimeNs,
		data:    buf,
	}
	elem := c.ll.PushFront(ent)
	c.items[k] = elem
	c.usedBytes += sz
	c.updateGaugesLocked()
	return true
}

// UpdateMetaIfMatch updates version/mtime in-place when ino and byte size match,
// or deletes the entry on mismatch.
func (c *LRUCache) UpdateMetaIfMatch(mount, relPath string, ino, expectedSize uint64, newVersion uint64, newMtimeNs int64) {
	c.mu.Lock()
	defer c.mu.Unlock()

	k := cacheKey{Mount: mount, Path: relPath}
	elem, ok := c.items[k]
	if !ok {
		return
	}
	ent := elem.Value.(*lruEntry)
	if ent.ino == ino && uint64(len(ent.data)) == expectedSize {
		ent.version = newVersion
		ent.mtimeNs = newMtimeNs
		return
	}
	c.removeElementLocked(elem, false)
	c.updateGaugesLocked()
}

// Delete removes a single entry if present.
func (c *LRUCache) Delete(mount, relPath string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if elem, ok := c.items[cacheKey{Mount: mount, Path: relPath}]; ok {
		c.removeElementLocked(elem, false)
		c.updateGaugesLocked()
	}
}

// DeleteOlderThan removes a cached entry only if its version is strictly less
// than minVersion.
func (c *LRUCache) DeleteOlderThan(mount, relPath string, minVersion uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if elem, ok := c.items[cacheKey{Mount: mount, Path: relPath}]; ok {
		ent := elem.Value.(*lruEntry)
		if ent.version < minVersion {
			c.removeElementLocked(elem, false)
			c.updateGaugesLocked()
		}
	}
}

// EvictPrefix removes dirPrefix and all entries under dirPrefix+"/" in mount.
func (c *LRUCache) EvictPrefix(mount, dirPrefix string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if dirPrefix == "" {
		for k, elem := range c.items {
			if k.Mount == mount {
				c.removeElementLocked(elem, false)
			}
		}
		c.updateGaugesLocked()
		return
	}

	subPrefix := dirPrefix + "/"
	for k, elem := range c.items {
		if k.Mount == mount && (k.Path == dirPrefix || strings.HasPrefix(k.Path, subPrefix)) {
			c.removeElementLocked(elem, false)
		}
	}
	c.updateGaugesLocked()
}

// ClearMount removes all cached entries for a single mount.
func (c *LRUCache) ClearMount(mount string) {
	c.EvictPrefix(mount, "")
}

// ClearAll removes every entry from the LRU cache.
func (c *LRUCache) ClearAll() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.ll.Init()
	c.items = make(map[cacheKey]*list.Element)
	c.usedBytes = 0
	c.updateGaugesLocked()
}

// ReconcileMount retains cached entries in mount that match valid metadata and
// deletes stale or missing entries.
func (c *LRUCache) ReconcileMount(mount string, valid map[string]EntryValidator) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for k, elem := range c.items {
		if k.Mount != mount {
			continue
		}
		ent := elem.Value.(*lruEntry)
		v, ok := valid[k.Path]
		if !ok || v.Ino != ent.ino || v.Size != uint64(len(ent.data)) || v.MtimeNs != ent.mtimeNs || v.Version != ent.version {
			c.removeElementLocked(elem, false)
		}
	}
	c.updateGaugesLocked()
}

// DoSingleflight coalesces concurrent cache misses for (mount, relPath) into a
// single fn execution while honoring per-caller ctx cancellation.
func (c *LRUCache) DoSingleflight(ctx context.Context, mount, relPath string, fn func() (LoadResult, error)) (LoadResult, error) {
	ch := c.sf.DoChan(mount+"\x00"+relPath, func() (any, error) {
		return fn()
	})
	select {
	case <-ctx.Done():
		return LoadResult{}, ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return LoadResult{}, res.Err
		}
		return res.Val.(LoadResult), nil
	}
}
