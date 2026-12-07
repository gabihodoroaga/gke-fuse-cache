package fusefs

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	cachev1 "github.com/gabihodoroaga/gke-fuse-cache/api/proto/v1"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/client"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/config"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/metrics"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/server"
	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
)

func setupFusefsTestEnv(t *testing.T) (*server.Storage, *client.Client, *Manager, *MultiMountInvalidator) {
	t.Helper()
	srvCfg := config.DefaultServerConfig()
	srvCfg.DataDir = t.TempDir()
	srvCfg.Exports = []string{"img", "var-cache"}
	srvCfg.FsyncWrites = false
	srvCfg.ListenAddr = "bufnet"
	srvCfg.InvalidationAckTimeout = 500 * time.Millisecond
	srvCfg.LeaseTTL = 2 * time.Second
	if err := srvCfg.Validate(); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	st, err := server.NewStorage(ctx, &srvCfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	lm := server.NewLeaseManager(&srvCfg, st.MetaIndex().CurrentSeq(), nil)
	lm.Start(ctx)

	lis := bufconn.Listen(2 << 20)
	srv := grpc.NewServer(grpc.MaxRecvMsgSize(8<<20), grpc.MaxSendMsgSize(8<<20))
	cachev1.RegisterCacheServiceServer(srv, server.NewGRPCService(st, lm))
	go func() { _ = srv.Serve(lis) }()

	t.Cleanup(func() {
		lm.Close()
		srv.Stop()
		_ = lis.Close()
	})

	cliCfg := config.DefaultClientConfig()
	cliCfg.ClientID = "fusefs-test"
	cliCfg.ServerAddr = "passthrough:///bufnet"
	cliCfg.Mounts = []config.MountConfig{
		{Export: "img", MountPoint: "/tmp/mnt/img"},
		{Export: "var-cache", MountPoint: "/tmp/mnt/var-cache"},
	}
	cliCfg.UID = 33
	cliCfg.GID = 33
	cliCfg.CacheSize = 256 * config.MiB
	cliCfg.MaxFileSize = 128 * config.MiB
	cliCfg.MaxDirtyBytes = 256 * config.MiB
	if err := cliCfg.Validate(); err != nil {
		t.Fatal(err)
	}

	reg := prometheus.NewRegistry()
	m := metrics.NewClientMetrics(reg)
	inv := NewMultiMountInvalidator()

	cli, err := client.NewClient(&cliCfg, client.ClientOptions{
		DialOptions: []grpc.DialOption{
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				return lis.DialContext(ctx)
			}),
		},
		Invalidator:         inv,
		Metrics:             m,
		ReconnectMinBackoff: 20 * time.Millisecond,
		ReconnectMaxBackoff: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := cli.Start(ctx); err != nil {
		t.Fatal(err)
	}

	mgr := NewManager(&cliCfg, cli, inv, reg)
	t.Cleanup(func() {
		_ = mgr.UnmountAll(context.Background())
		_ = cli.Close()
	})

	waitCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := cli.WaitReady(waitCtx); err != nil {
		t.Fatal(err)
	}
	return st, cli, mgr, inv
}

func TestFuseNodeAndHandlesWithoutMount(t *testing.T) {
	_, cli, mgr, _ := setupFusefsTestEnv(t)
	ctx := context.Background()

	mImg := mgr.Mount("img")
	if mImg == nil {
		t.Fatal("expected img MountFS")
	}

	// Verify Statfs on root node.
	var stOut fuse.StatfsOut
	if errno := mImg.root.Statfs(ctx, &stOut); errno != 0 || stOut.Bsize != 4096 {
		t.Fatalf("Statfs errno=%d bsize=%d", errno, stOut.Bsize)
	}

	// Create a file via client, then test writeFileHandle Write/Read/Flush/Getattr/Release.
	entry, err := cli.CreateFile(ctx, "img", "product.jpg", 0o644, true)
	if err != nil {
		t.Fatal(err)
	}

	wfh := newWriteFileHandle(mImg, "product.jpg", entry, 0o644, uint32(syscall.O_RDWR), nil, false)
	mImg.registerWriteHandle(wfh)

	// Open-fd read handle snapshot before write commits.
	rfh := &readFileHandle{mount: mImg, data: []byte("old-snapshot"), entry: entry}
	var rAttr fuse.AttrOut
	if errno := rfh.Getattr(ctx, &rAttr); errno != 0 {
		t.Fatalf("readFileHandle Getattr: %d", errno)
	}
	if rAttr.Uid != 33 || rAttr.Gid != 33 {
		t.Fatalf("expected fixed 33:33 UID/GID, got %d:%d", rAttr.Uid, rAttr.Gid)
	}
	readBuf := make([]byte, 32)
	res, errno := rfh.Read(ctx, readBuf, 0)
	if errno != 0 {
		t.Fatalf("readFileHandle Read: %d", errno)
	}
	gotSnap, _ := res.Bytes(readBuf)
	if string(gotSnap) != "old-snapshot" {
		t.Fatalf("readFileHandle Read = %q, want old-snapshot", gotSnap)
	}

	// Write to writeFileHandle and verify dirty size in Getattr before Flush.
	n, errno := wfh.Write(ctx, []byte("new-image-payload"), 0)
	if errno != 0 || int(n) != len("new-image-payload") {
		t.Fatalf("writeFileHandle Write: n=%d errno=%d", n, errno)
	}
	var wAttr fuse.AttrOut
	if errno := wfh.Getattr(ctx, &wAttr); errno != 0 {
		t.Fatalf("writeFileHandle Getattr: %d", errno)
	}
	if wAttr.Size != uint64(len("new-image-payload")) {
		t.Fatalf("dirty Getattr Size = %d, want %d", wAttr.Size, len("new-image-payload"))
	}

	// Attempting to write beyond 128 MiB must fail immediately with EFBIG.
	if _, errno := wfh.Write(ctx, []byte("x"), int64(128*config.MiB)); errno != syscall.EFBIG {
		t.Fatalf("expected EFBIG on >128MiB write, got %d", errno)
	}

	// Flush commits atomically to server.
	if errno := wfh.Flush(ctx); errno != 0 {
		t.Fatalf("writeFileHandle Flush: %d", errno)
	}
	if errno := wfh.Fsync(ctx, 0); errno != 0 {
		t.Fatalf("writeFileHandle Fsync: %d", errno)
	}
	if errno := wfh.Release(ctx); errno != 0 {
		t.Fatalf("writeFileHandle Release: %d", errno)
	}

	got, _, err := cli.ReadFile(ctx, "img", "product.jpg")
	if err != nil || string(got) != "new-image-payload" {
		t.Fatalf("ReadFile after Flush: got=%q err=%v", got, err)
	}

	// Test Setattr: chown (UID/GID) is no-op, chmod & utimens persist, truncate >128MiB returns EFBIG.
	var saIn fuse.SetAttrIn
	saIn.Valid = fuse.FATTR_UID | fuse.FATTR_GID | fuse.FATTR_MODE | fuse.FATTR_MTIME
	saIn.Uid = 1000
	saIn.Gid = 1000
	saIn.Mode = 0o640
	saIn.Mtime = 1732700000
	var saOut fuse.AttrOut
	// Exercise SetAttr via client + fillAttr to verify fixed 33:33.
	updated, err := cli.SetAttr(ctx, "img", "product.jpg", true, 0o640, true, 1732700000*1e9)
	if err != nil {
		t.Fatal(err)
	}
	mImg.fillAttr(updated, &saOut.Attr)
	if saOut.Uid != 33 || saOut.Gid != 33 || saOut.Mode&0o777 != 0o640 {
		t.Fatalf("unexpected attr after SetAttr: uid=%d gid=%d mode=%o", saOut.Uid, saOut.Gid, saOut.Mode)
	}

	// Verify Readdir on root returns product.jpg.
	ds, errno := mImg.root.Readdir(ctx)
	if errno != 0 {
		t.Fatalf("Readdir root: %d", errno)
	}
	defer ds.Close()
	if !ds.HasNext() {
		t.Fatal("expected Readdir entry")
	}
	de, errno := ds.Next()
	if errno != 0 || de.Name != "product.jpg" {
		t.Fatalf("Readdir entry: %+v errno=%d", de, errno)
	}

	// Verify truncate > 128 MiB in Setattr returns EFBIG.
	var bigIn fuse.SetAttrIn
	bigIn.Valid = fuse.FATTR_SIZE
	bigIn.Size = uint64(128*config.MiB) + 1
	var bigOut fuse.AttrOut
	if errno := mImg.root.Setattr(ctx, nil, &bigIn, &bigOut); errno != syscall.EFBIG {
		t.Fatalf("Setattr >128MiB errno=%d, want EFBIG", errno)
	}
}

func TestObservabilityEndpoints(t *testing.T) {
	_, _, mgr, _ := setupFusefsTestEnv(t)
	handler := mgr.HTTPHandler()

	// Before MountAll: /healthz=200, /readyz=503 (mounts not mounted yet).
	reqH := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	recH := httptest.NewRecorder()
	handler.ServeHTTP(recH, reqH)
	if recH.Code != http.StatusOK {
		t.Fatalf("/healthz = %d, want 200", recH.Code)
	}

	reqR := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	recR := httptest.NewRecorder()
	handler.ServeHTTP(recR, reqR)
	if recR.Code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz before mount = %d, want 503", recR.Code)
	}

	// Simulate mounts active -> /readyz=200.
	for _, m := range mgr.mounts {
		m.mounted.Store(true)
	}
	recR2 := httptest.NewRecorder()
	handler.ServeHTTP(recR2, reqR)
	if recR2.Code != http.StatusOK {
		t.Fatalf("/readyz when mounted = %d, want 200", recR2.Code)
	}

	// /metrics returns Prometheus text format.
	reqM := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	recM := httptest.NewRecorder()
	handler.ServeHTTP(recM, reqM)
	if recM.Code != http.StatusOK || !strings.Contains(recM.Body.String(), "fusecache_client_connection_state") {
		t.Fatalf("/metrics status=%d body_len=%d", recM.Code, recM.Body.Len())
	}

	// Reset mounted flag before cleanup since no real FUSE server was started.
	for _, m := range mgr.mounts {
		m.mounted.Store(false)
	}
}

func TestInvalidatorWorkerOrdering(t *testing.T) {
	_, _, mgr, inv := setupFusefsTestEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Dispatch PUT, UNLINK, RENAME_DIR, and InvalidateAll; all must complete cleanly.
	inv.Invalidate(ctx, client.InvalidationNotice{
		Event: &cachev1.InvalidationEvent{
			Seq: 1, Kind: cachev1.InvalidationKind_INVALIDATION_KIND_PUT, Mount: "img", Path: "a.jpg",
		},
		AffectedPaths: []string{"a.jpg"},
	})
	inv.Invalidate(ctx, client.InvalidationNotice{
		Event: &cachev1.InvalidationEvent{
			Seq: 2, Kind: cachev1.InvalidationKind_INVALIDATION_KIND_UNLINK, Mount: "img", Path: "a.jpg",
		},
		AffectedPaths: []string{"a.jpg"},
	})
	inv.Invalidate(ctx, client.InvalidationNotice{
		Event: &cachev1.InvalidationEvent{
			Seq: 3, Kind: cachev1.InvalidationKind_INVALIDATION_KIND_RENAME_DIR,
			Mount: "var-cache", Path: "prod", NewPath: "prod_old",
		},
		AffectedPaths: []string{"prod", "prod_old", "prod/a.php"},
	})
	inv.InvalidateAll(ctx, []string{"img", "var-cache"})

	if !mgr.Healthy() {
		t.Fatal("expected manager healthy")
	}
	if err := errors.New("unused"); err == nil {
		_ = bytes.Buffer{}
	}
}

type notifyCall struct {
	parent uint64
	name   string
}

type spyServerCallbacks struct {
	mu           sync.Mutex
	entryNotifs  []notifyCall
	deleteNotifs []notifyCall
}

func (s *spyServerCallbacks) DeleteNotify(parent uint64, _ uint64, name string) fuse.Status {
	s.mu.Lock()
	s.deleteNotifs = append(s.deleteNotifs, notifyCall{parent: parent, name: name})
	s.mu.Unlock()
	return fuse.OK
}

func (s *spyServerCallbacks) EntryNotify(parent uint64, name string) fuse.Status {
	s.mu.Lock()
	s.entryNotifs = append(s.entryNotifs, notifyCall{parent: parent, name: name})
	s.mu.Unlock()
	return fuse.OK
}

func (s *spyServerCallbacks) InodeNotify(_ uint64, _ int64, _ int64) fuse.Status {
	return fuse.OK
}

func (s *spyServerCallbacks) InodeRetrieveCache(_ uint64, _ int64, _ []byte) (int, fuse.Status) {
	return 0, fuse.OK
}

func (s *spyServerCallbacks) InodeNotifyStoreCache(_ uint64, _ int64, _ []byte) fuse.Status {
	return fuse.OK
}

func (s *spyServerCallbacks) hasEntryNotify(parent uint64, name string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.entryNotifs {
		if c.parent == parent && c.name == name {
			return true
		}
	}
	return false
}

func (s *spyServerCallbacks) hasDeleteNotify(parent uint64, name string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.deleteNotifs {
		if c.parent == parent && c.name == name {
			return true
		}
	}
	return false
}

func TestInvalidatePathNotifiesNegativeDentryWhenChildNil(t *testing.T) {
	_, cli, mgr, inv := setupFusefsTestEnv(t)
	ctx := context.Background()
	mImg := mgr.Mount("img")
	if mImg == nil {
		t.Fatal("expected img MountFS")
	}

	spy := &spyServerCallbacks{}
	rawFS := fs.NewNodeFS(mImg.root, &fs.Options{ServerCallbacks: spy})
	mImg.mounted.Store(true)
	defer mImg.mounted.Store(false)

	if _, err := cli.Mkdir(ctx, "img", "sub", 0o755); err != nil {
		t.Fatal(err)
	}

	var subOut fuse.EntryOut
	if st := rawFS.Lookup(nil, &fuse.InHeader{NodeId: 1}, "sub", &subOut); st != fuse.OK {
		t.Fatalf("Lookup(sub) status = %v", st)
	}

	// Simulate prior negative lookup on sub/new.txt.
	var negOut fuse.EntryOut
	if st := rawFS.Lookup(nil, &fuse.InHeader{NodeId: subOut.NodeId}, "new.txt", &negOut); st != fuse.ENOENT {
		t.Fatalf("expected ENOENT for negative lookup, got %v", st)
	}

	par := mImg.findInode("sub")
	if par == nil {
		t.Fatal("expected sub inode to exist")
	}
	if par.GetChild("new.txt") != nil {
		t.Fatal("expected child new.txt to be nil")
	}

	for _, tc := range []struct {
		kind cachev1.InvalidationKind
		name string
	}{
		{cachev1.InvalidationKind_INVALIDATION_KIND_CREATE, "new.txt"},
		{cachev1.InvalidationKind_INVALIDATION_KIND_MKDIR, "newdir"},
		{cachev1.InvalidationKind_INVALIDATION_KIND_SYMLINK, "newlink"},
	} {
		inv.Invalidate(ctx, client.InvalidationNotice{
			Event: &cachev1.InvalidationEvent{
				Seq:   10,
				Kind:  tc.kind,
				Mount: "img",
				Path:  "sub/" + tc.name,
			},
			AffectedPaths: []string{"sub/" + tc.name},
		})
		if !spy.hasEntryNotify(subOut.NodeId, tc.name) {
			t.Fatalf("expected EntryNotify(%d, %q) for %v when child is nil", subOut.NodeId, tc.name, tc.kind)
		}
	}

	// Locked parent directory must dispatch NotifyEntry asynchronously without deadlocking.
	mImg.lockDir("sub")
	inv.Invalidate(ctx, client.InvalidationNotice{
		Event: &cachev1.InvalidationEvent{
			Seq:   11,
			Kind:  cachev1.InvalidationKind_INVALIDATION_KIND_CREATE,
			Mount: "img",
			Path:  "sub/locked.txt",
		},
		AffectedPaths: []string{"sub/locked.txt"},
	})
	mImg.unlockDir("sub")
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && !spy.hasEntryNotify(subOut.NodeId, "locked.txt") {
		time.Sleep(5 * time.Millisecond)
	}
	if !spy.hasEntryNotify(subOut.NodeId, "locked.txt") {
		t.Fatalf("expected async EntryNotify(%d, %q) when parent dir locked", subOut.NodeId, "locked.txt")
	}

	// Delete event when child is nil must not call EntryNotify or DeleteNotify.
	inv.Invalidate(ctx, client.InvalidationNotice{
		Event: &cachev1.InvalidationEvent{
			Seq:   12,
			Kind:  cachev1.InvalidationKind_INVALIDATION_KIND_UNLINK,
			Mount: "img",
			Path:  "sub/gone.txt",
		},
		AffectedPaths: []string{"sub/gone.txt"},
	})
	if spy.hasEntryNotify(subOut.NodeId, "gone.txt") || spy.hasDeleteNotify(subOut.NodeId, "gone.txt") {
		t.Fatal("expected no NotifyEntry/NotifyDelete for UNLINK when child is nil")
	}
}
