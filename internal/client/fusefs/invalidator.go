package fusefs

import (
	"context"
	"strings"
	"sync"

	cachev1 "github.com/gabihodoroaga/gke-fuse-cache/api/proto/v1"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/client"
	"github.com/hanwen/go-fuse/v2/fs"
)

type invalJob struct {
	notice *client.InvalidationNotice
	all    bool
	done   chan struct{}
}

// MultiMountInvalidator routes kernel cache invalidations to dedicated
// per-mount worker goroutines so Notify* upcalls execute with zero locks held
// before returning to the transport layer to send InvalidationAck.
type MultiMountInvalidator struct {
	mu     sync.RWMutex
	mounts map[string]*MountFS
}

// NewMultiMountInvalidator creates a MultiMountInvalidator.
func NewMultiMountInvalidator() *MultiMountInvalidator {
	return &MultiMountInvalidator{
		mounts: make(map[string]*MountFS),
	}
}

func (mi *MultiMountInvalidator) registerMount(export string, m *MountFS) {
	mi.mu.Lock()
	mi.mounts[export] = m
	mi.mu.Unlock()
}

// Invalidate blocks until the kernel page/dentry cache for the affected paths
// has been purged on the target mount.
func (mi *MultiMountInvalidator) Invalidate(ctx context.Context, notice client.InvalidationNotice) {
	if notice.Event == nil {
		return
	}
	mi.mu.RLock()
	m := mi.mounts[notice.Event.Mount]
	mi.mu.RUnlock()
	if m == nil {
		return
	}
	m.dispatchInvalidation(ctx, invalJob{
		notice: &notice,
		done:   make(chan struct{}),
	})
}

// InvalidateAll purges all cached kernel entries across the given mounts.
func (mi *MultiMountInvalidator) InvalidateAll(ctx context.Context, exports []string) {
	mi.mu.RLock()
	targets := make([]*MountFS, 0, len(exports))
	for _, exp := range exports {
		if m := mi.mounts[exp]; m != nil {
			targets = append(targets, m)
		}
	}
	mi.mu.RUnlock()

	var wg sync.WaitGroup
	for _, m := range targets {
		wg.Add(1)
		go func(mount *MountFS) {
			defer wg.Done()
			mount.dispatchInvalidation(ctx, invalJob{
				all:  true,
				done: make(chan struct{}),
			})
		}(m)
	}
	wg.Wait()
}

func (m *MountFS) dispatchInvalidation(ctx context.Context, job invalJob) {
	select {
	case m.invalCh <- job:
	case <-m.stopCh:
		return
	case <-ctx.Done():
		return
	}

	select {
	case <-job.done:
	case <-m.stopCh:
	case <-ctx.Done():
	}
}

func (m *MountFS) invalidationWorker() {
	defer m.workerWg.Done()
	for {
		select {
		case <-m.stopCh:
			return
		case job := <-m.invalCh:
			if m.mounted.Load() {
				if job.all {
					m.purgeAllKernelCaches()
				} else if job.notice != nil {
					m.applyKernelInvalidation(*job.notice)
				}
			}
			close(job.done)
		}
	}
}

func (m *MountFS) findInode(relPath string) *fs.Inode {
	cur := m.root.EmbeddedInode()
	if cur == nil || relPath == "" {
		return cur
	}
	for _, seg := range strings.Split(relPath, "/") {
		if seg == "" {
			continue
		}
		cur = cur.GetChild(seg)
		if cur == nil {
			return nil
		}
	}
	return cur
}

func splitRel(rel string) (parent, base string) {
	if rel == "" {
		return "", ""
	}
	idx := strings.LastIndexByte(rel, '/')
	if idx < 0 {
		return "", rel
	}
	return rel[:idx], rel[idx+1:]
}

func (m *MountFS) invalidatePath(relPath string, isDelete bool) {
	parPath, base := splitRel(relPath)
	if base == "" {
		return
	}
	par := m.findInode(parPath)
	if par == nil {
		return
	}
	ch := par.GetChild(base)
	if ch == nil {
		if !isDelete {
			if !m.isDirLocked(parPath) {
				_ = par.NotifyEntry(base)
			} else {
				go func(p *fs.Inode, name string) {
					_ = p.NotifyEntry(name)
				}(par, base)
			}
		}
		return
	}
	if !ch.IsDir() {
		_ = ch.NotifyContent(0, -1)
	}
	if !m.isDirLocked(parPath) {
		if isDelete {
			_ = par.NotifyDelete(base, ch)
		}
		_ = par.NotifyEntry(base)
	} else {
		go func(p, c *fs.Inode, name string, del bool) {
			if del {
				_ = p.NotifyDelete(name, c)
			}
			_ = p.NotifyEntry(name)
		}(par, ch, base, isDelete)
	}
}

func (m *MountFS) applyKernelInvalidation(notice client.InvalidationNotice) {
	ev := notice.Event
	if ev == nil {
		return
	}

	switch ev.Kind {
	case cachev1.InvalidationKind_INVALIDATION_KIND_PUT,
		cachev1.InvalidationKind_INVALIDATION_KIND_TRUNCATE,
		cachev1.InvalidationKind_INVALIDATION_KIND_SETATTR,
		cachev1.InvalidationKind_INVALIDATION_KIND_CREATE,
		cachev1.InvalidationKind_INVALIDATION_KIND_SYMLINK,
		cachev1.InvalidationKind_INVALIDATION_KIND_MKDIR:
		m.invalidatePath(ev.Path, false)

	case cachev1.InvalidationKind_INVALIDATION_KIND_UNLINK,
		cachev1.InvalidationKind_INVALIDATION_KIND_RMDIR:
		m.invalidatePath(ev.Path, true)

	case cachev1.InvalidationKind_INVALIDATION_KIND_RENAME_FILE,
		cachev1.InvalidationKind_INVALIDATION_KIND_RENAME_DIR:
		for _, p := range notice.AffectedPaths {
			parPath, base := splitRel(p)
			if base == "" {
				continue
			}
			if par := m.findInode(parPath); par != nil {
				if ch := par.GetChild(base); ch != nil && !ch.IsDir() {
					_ = ch.NotifyContent(0, -1)
				}
			}
		}
		for _, p := range notice.AffectedPaths {
			parPath, base := splitRel(p)
			if base == "" {
				continue
			}
			if par := m.findInode(parPath); par != nil {
				if par.GetChild(base) != nil || p == ev.NewPath {
					if !m.isDirLocked(parPath) {
						_ = par.NotifyEntry(base)
					} else {
						go func(parent *fs.Inode, name string) {
							_ = parent.NotifyEntry(name)
						}(par, base)
					}
				}
			}
		}
	}
}

func (m *MountFS) purgeAllKernelCaches() {
	root := m.root.EmbeddedInode()
	if root == nil {
		return
	}
	var walk func(node *fs.Inode)
	walk = func(node *fs.Inode) {
		children := node.Children()
		for name, ch := range children {
			_ = ch.NotifyContent(0, -1)
			_ = node.NotifyEntry(name)
			walk(ch)
		}
	}
	walk(root)
}
