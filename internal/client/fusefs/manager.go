package fusefs

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	cachev1 "github.com/gabihodoroaga/gke-fuse-cache/api/proto/v1"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/client"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/config"
	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// MountFS represents one configured export mounted at a local FUSE mountpoint.
type MountFS struct {
	export     string
	mountPoint string
	cfg        *config.ClientConfig
	client     *client.Client

	root       *fuseNode
	server     *fuse.Server
	mounted    atomic.Bool
	unhealthy  atomic.Bool
	dirLockMu   sync.Mutex
	lockedDirs  map[string]int
	dirNotifies map[string]*dirNotifyQueue

	invalCh  chan invalJob
	stopCh   chan struct{}
	stopOnce sync.Once
	workerWg sync.WaitGroup

	handlesMu sync.Mutex
	handles   map[*writeFileHandle]struct{}
}

type dirNotifyQueue struct {
	fns  []func()
	done chan struct{}
}

const dirNotifySyncWait = 5 * time.Millisecond

func newMountFS(cfg *config.ClientConfig, cli *client.Client, mc config.MountConfig) *MountFS {
	m := &MountFS{
		export:     mc.Export,
		mountPoint: mc.MountPoint,
		cfg:        cfg,
		client:     cli,
		invalCh:    make(chan invalJob, 1024),
		stopCh:     make(chan struct{}),
		handles:     make(map[*writeFileHandle]struct{}),
		lockedDirs:  make(map[string]int),
		dirNotifies: make(map[string]*dirNotifyQueue),
	}
	m.root = &fuseNode{mount: m}
	m.workerWg.Add(1)
	go m.invalidationWorker()
	return m
}

func (m *MountFS) stopWorker() {
	m.stopOnce.Do(func() {
		close(m.stopCh)
	})
	m.workerWg.Wait()
}

func (m *MountFS) lockDir(relDir string) {
	m.dirLockMu.Lock()
	m.lockedDirs[relDir]++
	m.dirLockMu.Unlock()
}

func (m *MountFS) unlockDir(relDir string) {
	m.dirLockMu.Lock()
	if n := m.lockedDirs[relDir] - 1; n <= 0 {
		delete(m.lockedDirs, relDir)
	} else {
		m.lockedDirs[relDir] = n
	}
	m.dirLockMu.Unlock()
}

func (m *MountFS) isDirLocked(relDir string) bool {
	m.dirLockMu.Lock()
	locked := m.lockedDirs[relDir] > 0
	m.dirLockMu.Unlock()
	return locked
}

func (m *MountFS) runDirNotify(parPath string, fn func()) {
	m.dirLockMu.Lock()
	if q, active := m.dirNotifies[parPath]; active {
		q.fns = append(q.fns, fn)
		m.dirLockMu.Unlock()
		return
	}
	locked := m.lockedDirs[parPath] > 0
	q := &dirNotifyQueue{
		fns:  []func(){fn},
		done: make(chan struct{}),
	}
	m.dirNotifies[parPath] = q
	m.dirLockMu.Unlock()

	go func() {
		defer close(q.done)
		for {
			m.dirLockMu.Lock()
			if len(q.fns) == 0 {
				delete(m.dirNotifies, parPath)
				m.dirLockMu.Unlock()
				return
			}
			next := q.fns[0]
			q.fns[0] = nil
			q.fns = q.fns[1:]
			m.dirLockMu.Unlock()

			next()
		}
	}()

	if locked {
		return
	}

	timer := time.NewTimer(dirNotifySyncWait)
	defer timer.Stop()
	select {
	case <-q.done:
	case <-timer.C:
	case <-m.stopCh:
	}
}

func (m *MountFS) registerWriteHandle(h *writeFileHandle) {
	m.handlesMu.Lock()
	m.handles[h] = struct{}{}
	m.handlesMu.Unlock()
}

func (m *MountFS) unregisterWriteHandle(h *writeFileHandle) {
	m.handlesMu.Lock()
	delete(m.handles, h)
	m.handlesMu.Unlock()
}

func (m *MountFS) dirtyFileSize(relPath string) (uint64, bool) {
	m.handlesMu.Lock()
	defer m.handlesMu.Unlock()
	for h := range m.handles {
		h.mu.Lock()
		p := h.path
		dirty := h.dirty
		sz := uint64(len(h.buf))
		h.mu.Unlock()
		if dirty && p == relPath {
			return sz, true
		}
	}
	return 0, false
}

func (m *MountFS) flushHandlesForPath(ctx context.Context, relPath string) syscall.Errno {
	m.handlesMu.Lock()
	var list []*writeFileHandle
	for h := range m.handles {
		list = append(list, h)
	}
	m.handlesMu.Unlock()

	for _, h := range list {
		h.mu.Lock()
		match := hasPathPrefix(h.path, relPath)
		var errno syscall.Errno
		if match && h.dirty {
			errno = h.flushLocked(ctx)
		}
		h.mu.Unlock()
		if errno != 0 {
			return errno
		}
	}
	return 0
}

func (m *MountFS) repathOpenHandles(oldRel, newRel string) {
	m.handlesMu.Lock()
	var list []*writeFileHandle
	for h := range m.handles {
		list = append(list, h)
	}
	m.handlesMu.Unlock()

	for _, h := range list {
		h.mu.Lock()
		if h.path == oldRel {
			h.path = newRel
		} else if strings.HasPrefix(h.path, oldRel+"/") {
			h.path = newRel + strings.TrimPrefix(h.path, oldRel)
		}
		h.mu.Unlock()
	}
}

func (m *MountFS) flushAllDirtyHandles(ctx context.Context) {
	m.handlesMu.Lock()
	var list []*writeFileHandle
	for h := range m.handles {
		list = append(list, h)
	}
	m.handlesMu.Unlock()

	for _, h := range list {
		_ = h.Flush(ctx)
	}
}

// ensureDirChain recreates any ancestor directories of dirRel that may have
// been concurrently pruned by a peer's rmdir between VFS Lookup and Create/Mkdir/Flush.
func (m *MountFS) ensureDirChain(ctx context.Context, dirRel string) error {
	if dirRel == "" {
		return nil
	}
	parts := strings.Split(dirRel, "/")
	cur := ""
	for _, seg := range parts {
		if seg == "" || seg == "." {
			continue
		}
		if cur == "" {
			cur = seg
		} else {
			cur = cur + "/" + seg
		}
		if _, err := m.client.Mkdir(ctx, m.export, cur, 0o755); err != nil {
			if errors.Is(err, syscall.EEXIST) {
				continue
			}
			return err
		}
	}
	return nil
}

func (m *MountFS) truncatePath(ctx context.Context, relPath string, size uint64, preferred *writeFileHandle) (*cachev1.MetaEntry, syscall.Errno) {
	if size > uint64(m.cfg.MaxFileSize) {
		return nil, syscall.EFBIG
	}

	m.handlesMu.Lock()
	var list []*writeFileHandle
	for h := range m.handles {
		list = append(list, h)
	}
	m.handlesMu.Unlock()

	var matching []*writeFileHandle
	seenPreferred := false
	for _, h := range list {
		if h == preferred {
			seenPreferred = true
		}
		h.mu.Lock()
		match := h.path == relPath
		h.mu.Unlock()
		if match {
			matching = append(matching, h)
		}
	}
	if preferred != nil && !seenPreferred {
		preferred.mu.Lock()
		match := preferred.path == relPath
		preferred.mu.Unlock()
		if match {
			matching = append(matching, preferred)
		}
	}

	if len(matching) == 0 {
		entry, err := m.client.Truncate(ctx, m.export, relPath, size)
		if err != nil {
			return nil, client.ToErrno(err)
		}
		return entry, 0
	}

	var primary *writeFileHandle
	if preferred != nil {
		for _, h := range matching {
			if h == preferred {
				h.mu.Lock()
				dirty := h.dirty
				h.mu.Unlock()
				if dirty {
					primary = h
				}
				break
			}
		}
	}
	if primary == nil {
		for _, h := range matching {
			h.mu.Lock()
			dirty := h.dirty
			h.mu.Unlock()
			if dirty {
				primary = h
				break
			}
		}
	}
	if primary == nil && preferred != nil {
		for _, h := range matching {
			if h == preferred {
				primary = h
				break
			}
		}
	}
	if primary == nil {
		primary = matching[0]
	}

	primary.mu.Lock()
	if primary.path != relPath {
		primary.mu.Unlock()
		entry, err := m.client.Truncate(ctx, m.export, relPath, size)
		if err != nil {
			return nil, client.ToErrno(err)
		}
		return entry, 0
	}
	entry, errno := primary.truncateAndCommitLocked(ctx, size)
	var bufSnapshot []byte
	if errno == 0 && len(matching) > 1 && len(primary.buf) > 0 {
		bufSnapshot = make([]byte, len(primary.buf))
		copy(bufSnapshot, primary.buf)
	}
	primary.mu.Unlock()
	if errno != 0 {
		return nil, errno
	}

	for _, h := range matching {
		if h == primary {
			continue
		}
		h.mu.Lock()
		if h.path == relPath {
			_ = h.syncTruncatedLocked(bufSnapshot, entry)
		}
		h.mu.Unlock()
	}
	return entry, 0
}

func (m *MountFS) updateOpenHandlesAttr(relPath string, setMode bool, mode uint32, setMtime bool, mtimeNs int64) {
	if !setMode && !setMtime {
		return
	}
	m.handlesMu.Lock()
	var list []*writeFileHandle
	for h := range m.handles {
		list = append(list, h)
	}
	m.handlesMu.Unlock()

	for _, h := range list {
		h.mu.Lock()
		if h.path == relPath {
			if setMode {
				h.mode = mode & 0o7777
			}
			if setMtime {
				h.setMtime = true
				h.mtimeNs = mtimeNs
			}
		}
		h.mu.Unlock()
	}
}

// Manager coordinates multiple simultaneous FUSE mounts, kernel invalidators,
// dirty handle flushing, and HTTP health/readiness/metrics endpoints.
type Manager struct {
	cfg          *config.ClientConfig
	client       *client.Client
	gatherer     prometheus.Gatherer
	invalidator  *MultiMountInvalidator
	mounts       []*MountFS
	mountsByName map[string]*MountFS

	shuttingDown atomic.Bool
	waitWg       sync.WaitGroup
}

// NewManager creates a multi-mount FUSE manager and registers all configured mounts
// with invalidator.
func NewManager(
	cfg *config.ClientConfig,
	cli *client.Client,
	inv *MultiMountInvalidator,
	gatherer prometheus.Gatherer,
) *Manager {
	mgr := &Manager{
		cfg:          cfg,
		client:       cli,
		gatherer:     gatherer,
		invalidator:  inv,
		mounts:       make([]*MountFS, 0, len(cfg.Mounts)),
		mountsByName: make(map[string]*MountFS, len(cfg.Mounts)),
	}
	for _, mc := range cfg.Mounts {
		mfs := newMountFS(cfg, cli, mc)
		mgr.mounts = append(mgr.mounts, mfs)
		mgr.mountsByName[mc.Export] = mfs
		if inv != nil {
			inv.registerMount(mc.Export, mfs)
		}
	}
	return mgr
}

// Mount returns the MountFS for a given export name.
func (mgr *Manager) Mount(export string) *MountFS {
	return mgr.mountsByName[export]
}

// MountAll waits for the client's initial metadata snapshot sync and mounts
// all configured FUSE filesystems concurrently.
func (mgr *Manager) MountAll(ctx context.Context) error {
	if err := mgr.client.WaitReady(ctx); err != nil {
		return fmt.Errorf("wait client initial sync: %w", err)
	}

	for _, mfs := range mgr.mounts {
		if err := os.MkdirAll(mfs.mountPoint, 0o755); err != nil {
			_ = mgr.UnmountAll(context.Background())
			return fmt.Errorf("create mountpoint %q: %w", mfs.mountPoint, err)
		}

		entryTimeout := mgr.cfg.EntryTimeout
		attrTimeout := mgr.cfg.AttrTimeout
		if mgr.cfg.DirectIO {
			entryTimeout = 0
			attrTimeout = 0
		}

		opts := &fs.Options{
			MountOptions: fuse.MountOptions{
				AllowOther:        mgr.cfg.AllowOther,
				FsName:            "fusecache-" + mfs.export,
				Name:              "fusecache",
				ExtraCapabilities: fuse.CAP_ATOMIC_O_TRUNC,
			},
			EntryTimeout: &entryTimeout,
			AttrTimeout:  &attrTimeout,
		}

		srv, err := fs.Mount(mfs.mountPoint, mfs.root, opts)
		if err != nil {
			_ = mgr.UnmountAll(context.Background())
			return fmt.Errorf("mount %s at %q: %w", mfs.export, mfs.mountPoint, err)
		}
		mfs.server = srv
		mfs.mounted.Store(true)

		mgr.waitWg.Add(1)
		go func(m *MountFS) {
			defer mgr.waitWg.Done()
			m.server.Wait()
			m.mounted.Store(false)
			if !mgr.shuttingDown.Load() {
				m.unhealthy.Store(true)
			}
		}(mfs)
	}
	return nil
}

// Healthy reports whether no FUSE mount loop has crashed unexpectedly.
func (mgr *Manager) Healthy() bool {
	if mgr.shuttingDown.Load() {
		return false
	}
	for _, m := range mgr.mounts {
		if m.unhealthy.Load() {
			return false
		}
	}
	return true
}

// AllMounted reports whether every configured FUSE mount is active.
func (mgr *Manager) AllMounted() bool {
	for _, m := range mgr.mounts {
		if !m.mounted.Load() {
			return false
		}
	}
	return len(mgr.mounts) > 0
}

// Ready reports true only when initial sync completed and all mounts are active.
func (mgr *Manager) Ready() bool {
	return !mgr.shuttingDown.Load() && mgr.client.Ready() && mgr.AllMounted() && mgr.Healthy()
}

// UnmountAll flushes open dirty handles, unmounts every FUSE filesystem cleanly
// (with fusermount3 -uz fallback on timeout/error), and stops invalidation workers.
func (mgr *Manager) UnmountAll(ctx context.Context) error {
	mgr.shuttingDown.Store(true)

	var firstErr error
	for _, m := range mgr.mounts {
		m.flushAllDirtyHandles(ctx)
		if m.server != nil && m.mounted.Load() {
			if err := m.server.Unmount(); err != nil {
				// Fallback to lazy unmount if normal unmount fails.
				_ = exec.CommandContext(ctx, "fusermount3", "-uz", m.mountPoint).Run()
				if firstErr == nil {
					firstErr = err
				}
			}
			m.mounted.Store(false)
		}
		m.stopWorker()
	}

	done := make(chan struct{})
	go func() {
		mgr.waitWg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
	}
	return firstErr
}

// HTTPHandler returns an HTTP handler serving /healthz, /readyz, and /metrics.
func (mgr *Manager) HTTPHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		if !mgr.Healthy() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("unhealthy\n"))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !mgr.Ready() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("not ready\n"))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ready\n"))
	})
	if mgr.gatherer != nil {
		mux.Handle("/metrics", promhttp.HandlerFor(mgr.gatherer, promhttp.HandlerOpts{}))
	}
	return mux
}
