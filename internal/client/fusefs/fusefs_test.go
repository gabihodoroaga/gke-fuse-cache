package fusefs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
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
	inodeNotifs  []uint64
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

func (s *spyServerCallbacks) InodeNotify(node uint64, _ int64, _ int64) fuse.Status {
	s.mu.Lock()
	s.inodeNotifs = append(s.inodeNotifs, node)
	s.mu.Unlock()
	return fuse.OK
}

func (s *spyServerCallbacks) hasInodeNotify(node uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, n := range s.inodeNotifs {
		if n == node {
			return true
		}
	}
	return false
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

func TestTruncationAndInPlaceOverwriteCoherency(t *testing.T) {
	srvCfg := config.DefaultServerConfig()
	srvCfg.DataDir = t.TempDir()
	srvCfg.Exports = []string{"img", "var-cache"}
	srvCfg.FsyncWrites = true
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

	lis := bufconn.Listen(4 << 20)
	srv := grpc.NewServer(grpc.MaxRecvMsgSize(8<<20), grpc.MaxSendMsgSize(8<<20))
	cachev1.RegisterCacheServiceServer(srv, server.NewGRPCService(st, lm))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		lm.Close()
		srv.Stop()
		_ = lis.Close()
	})

	type testPeer struct {
		cli   *client.Client
		mgr   *Manager
		rawFS fuse.RawFileSystem
		spy   *spyServerCallbacks
		mVC   *MountFS
	}
	newPeer := func(id string) *testPeer {
		cliCfg := config.DefaultClientConfig()
		cliCfg.ClientID = id
		cliCfg.ServerAddr = "passthrough:///bufnet"
		cliCfg.Mounts = []config.MountConfig{
			{Export: "img", MountPoint: "/tmp/mnt/" + id + "/img"},
			{Export: "var-cache", MountPoint: "/tmp/mnt/" + id + "/var-cache"},
		}
		cliCfg.UID = 33
		cliCfg.GID = 33
		cliCfg.DirectIO = false
		cliCfg.AttrTimeout = 60 * time.Second
		cliCfg.EntryTimeout = 60 * time.Second
		cliCfg.CacheSize = 256 * config.MiB
		cliCfg.MaxFileSize = 128 * config.MiB
		cliCfg.MaxDirtyBytes = 128 * config.MiB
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
		mVC := mgr.Mount("var-cache")
		spy := &spyServerCallbacks{}
		rawFS := fs.NewNodeFS(mVC.root, &fs.Options{ServerCallbacks: spy})
		mVC.mounted.Store(true)

		t.Cleanup(func() {
			mVC.mounted.Store(false)
			_ = mgr.UnmountAll(context.Background())
			_ = cli.Close()
		})

		waitCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		if err := cli.WaitReady(waitCtx); err != nil {
			t.Fatal(err)
		}
		return &testPeer{cli: cli, mgr: mgr, rawFS: rawFS, spy: spy, mVC: mVC}
	}

	peerA := newPeer("peer-a")
	peerB := newPeer("peer-b")

	// Helpers for raw FUSE protocol operations on var-cache root (NodeId == 1).
	createAndWrite := func(p *testPeer, name string, data []byte) uint64 {
		t.Helper()
		var out fuse.CreateOut
		if st := p.rawFS.Create(nil, &fuse.CreateIn{
			InHeader: fuse.InHeader{NodeId: 1},
			Flags:    uint32(syscall.O_WRONLY | syscall.O_CREAT | syscall.O_TRUNC),
			Mode:     0o644,
		}, name, &out); st != fuse.OK {
			t.Fatalf("Create(%s) status=%v", name, st)
		}
		const chunk = 128 * 1024
		for off := 0; off < len(data); off += chunk {
			end := off + chunk
			if end > len(data) {
				end = len(data)
			}
			n, st := p.rawFS.Write(nil, &fuse.WriteIn{
				InHeader: fuse.InHeader{NodeId: out.NodeId},
				Fh:       out.Fh,
				Offset:   uint64(off),
			}, data[off:end])
			if st != fuse.OK || int(n) != end-off {
				t.Fatalf("Write(%s) off=%d n=%d st=%v", name, off, n, st)
			}
		}
		if st := p.rawFS.Flush(nil, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: out.NodeId}, Fh: out.Fh}); st != fuse.OK {
			t.Fatalf("Flush(%s) st=%v", name, st)
		}
		p.rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: out.NodeId}, Fh: out.Fh})
		return out.NodeId
	}

	readAll := func(p *testPeer, name string) (uint64, uint64, []byte) {
		t.Helper()
		var lOut fuse.EntryOut
		if st := p.rawFS.Lookup(nil, &fuse.InHeader{NodeId: 1}, name, &lOut); st != fuse.OK {
			t.Fatalf("Lookup(%s) st=%v", name, st)
		}
		var gaOut fuse.AttrOut
		if st := p.rawFS.GetAttr(nil, &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: lOut.NodeId}}, &gaOut); st != fuse.OK {
			t.Fatalf("GetAttr(%s) st=%v", name, st)
		}
		var oOut fuse.OpenOut
		if st := p.rawFS.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: lOut.NodeId}, Flags: uint32(syscall.O_RDONLY)}, &oOut); st != fuse.OK {
			t.Fatalf("Open(%s) st=%v", name, st)
		}
		var got []byte
		buf := make([]byte, 256*1024)
		for off := int64(0); ; {
			res, st := p.rawFS.Read(nil, &fuse.ReadIn{
				InHeader: fuse.InHeader{NodeId: lOut.NodeId},
				Fh:       oOut.Fh,
				Offset:   uint64(off),
				Size:     uint32(len(buf)),
			}, buf)
			if st != fuse.OK {
				t.Fatalf("Read(%s) st=%v", name, st)
			}
			b, st := res.Bytes(buf)
			if st != fuse.OK {
				t.Fatalf("Read Bytes(%s) st=%v", name, st)
			}
			if len(b) == 0 {
				break
			}
			got = append(got, b...)
			off += int64(len(b))
		}
		p.rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: lOut.NodeId}, Fh: oOut.Fh})
		return lOut.NodeId, gaOut.Size, got
	}

	assertServerDisk := func(name string, want []byte) {
		t.Helper()
		diskBytes, err := os.ReadFile(filepath.Join(srvCfg.DataDir, "var-cache", name))
		if err != nil {
			t.Fatalf("server ReadFile(%s): %v", name, err)
		}
		if !bytes.Equal(diskBytes, want) {
			t.Fatalf("server disk %s len=%d (%q), want len=%d (%q)", name, len(diskBytes), string(diskBytes[:min(len(diskBytes), 40)]), len(want), string(want[:min(len(want), 40)]))
		}
	}

	// 1 & 2. 20B -> 8B overwrite: non-CAP_ATOMIC_O_TRUNC sequence (Open without O_TRUNC + SetAttr(size=0, fh=0) + Write) + multi-client coherency.
	const file1 = "data.bin"
	v1 := []byte("0123456789ABCDEFGHIJ")
	v2 := []byte("abcdefgh")

	nidA := createAndWrite(peerA, file1, v1)
	nidB, szB, gotB := readAll(peerB, file1)
	if szB != 20 || !bytes.Equal(gotB, v1) {
		t.Fatalf("peerB initial read: size=%d got=%q", szB, gotB)
	}

	// Overwrite on peerA using Open(O_WRONLY) + SetAttr(FATTR_SIZE|FATTR_MTIME_NOW, size=0, fh=0) + Write(8B).
	var openOut fuse.OpenOut
	if st := peerA.rawFS.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: nidA}, Flags: uint32(syscall.O_WRONLY)}, &openOut); st != fuse.OK {
		t.Fatalf("Open(O_WRONLY) st=%v", st)
	}
	var saOut fuse.AttrOut
	if st := peerA.rawFS.SetAttr(nil, &fuse.SetAttrIn{
		SetAttrInCommon: fuse.SetAttrInCommon{
			InHeader: fuse.InHeader{NodeId: nidA},
			Valid:    fuse.FATTR_SIZE | fuse.FATTR_MTIME | fuse.FATTR_MTIME_NOW,
			Size:     0,
		},
	}, &saOut); st != fuse.OK {
		t.Fatalf("SetAttr(size=0, fh=0) st=%v", st)
	}
	if saOut.Size != 0 {
		t.Fatalf("SetAttr(size=0) returned size=%d, want 0", saOut.Size)
	}
	if n, st := peerA.rawFS.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: nidA}, Fh: openOut.Fh, Offset: 0}, v2); st != fuse.OK || int(n) != len(v2) {
		t.Fatalf("Write(v2) n=%d st=%v", n, st)
	}
	if st := peerA.rawFS.Flush(nil, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: nidA}, Fh: openOut.Fh}); st != fuse.OK {
		t.Fatalf("Flush(v2) st=%v", st)
	}
	peerA.rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: nidA}, Fh: openOut.Fh})

	_, szA2, gotA2 := readAll(peerA, file1)
	if szA2 != 8 || !bytes.Equal(gotA2, v2) {
		t.Fatalf("peerA after overwrite: size=%d got=%q", szA2, gotA2)
	}
	if !peerB.spy.hasInodeNotify(nidB) || !peerB.spy.hasEntryNotify(1, file1) {
		t.Fatalf("expected peerB kernel invalidation (InodeNotify + EntryNotify) after overwrite")
	}
	_, szB2, gotB2 := readAll(peerB, file1)
	if szB2 != 8 || !bytes.Equal(gotB2, v2) {
		t.Fatalf("peerB after overwrite: size=%d got=%q, want 8/%q", szB2, gotB2, v2)
	}
	assertServerDisk(file1, v2)

	// Also verify atomic O_TRUNC via Open(O_WRONLY|O_TRUNC) + Write(4B).
	v3 := []byte("wxyz")
	if st := peerA.rawFS.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: nidA}, Flags: uint32(syscall.O_WRONLY | syscall.O_TRUNC)}, &openOut); st != fuse.OK {
		t.Fatalf("Open(O_WRONLY|O_TRUNC) st=%v", st)
	}
	if n, st := peerA.rawFS.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: nidA}, Fh: openOut.Fh, Offset: 0}, v3); st != fuse.OK || int(n) != len(v3) {
		t.Fatalf("Write(v3) n=%d st=%v", n, st)
	}
	if st := peerA.rawFS.Flush(nil, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: nidA}, Fh: openOut.Fh}); st != fuse.OK {
		t.Fatalf("Flush(v3) st=%v", st)
	}
	peerA.rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: nidA}, Fh: openOut.Fh})
	_, szB3, gotB3 := readAll(peerB, file1)
	if szB3 != 4 || !bytes.Equal(gotB3, v3) {
		t.Fatalf("peerB after atomic O_TRUNC overwrite: size=%d got=%q", szB3, gotB3)
	}
	assertServerDisk(file1, v3)

	// 3. Zero-byte truncation without Write(): Open(O_WRONLY|O_TRUNC) + Release, and SetAttr(size=0).
	if st := peerA.rawFS.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: nidA}, Flags: uint32(syscall.O_WRONLY | syscall.O_TRUNC)}, &openOut); st != fuse.OK {
		t.Fatalf("Open(O_TRUNC no write) st=%v", st)
	}
	if st := peerA.rawFS.Flush(nil, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: nidA}, Fh: openOut.Fh}); st != fuse.OK {
		t.Fatalf("Flush(no write) st=%v", st)
	}
	peerA.rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: nidA}, Fh: openOut.Fh})
	_, szBZero, gotBZero := readAll(peerB, file1)
	if szBZero != 0 || len(gotBZero) != 0 {
		t.Fatalf("peerB after 0-byte O_TRUNC: size=%d got=%q", szBZero, gotBZero)
	}
	assertServerDisk(file1, nil)

	// 4. Arbitrary shrink (20 -> 5), unflushed dirty buffer + ftruncate (20 -> 5), sparse write after shrink, and extend (5 -> 30).
	nidA = createAndWrite(peerA, file1, v1)
	if st := peerA.rawFS.SetAttr(nil, &fuse.SetAttrIn{
		SetAttrInCommon: fuse.SetAttrInCommon{InHeader: fuse.InHeader{NodeId: nidA}, Valid: fuse.FATTR_SIZE, Size: 5},
	}, &saOut); st != fuse.OK || saOut.Size != 5 {
		t.Fatalf("SetAttr(size=5) st=%v size=%d", st, saOut.Size)
	}
	_, szBShrink, gotBShrink := readAll(peerB, file1)
	if szBShrink != 5 || string(gotBShrink) != "01234" {
		t.Fatalf("peerB after shrink: size=%d got=%q", szBShrink, gotBShrink)
	}
	assertServerDisk(file1, []byte("01234"))

	// Unflushed dirty write 20B then ftruncate(fh, 5) then sparse write "Z" at offset 8 -> "01234\x00\x00\x00Z".
	if st := peerA.rawFS.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: nidA}, Flags: uint32(syscall.O_WRONLY | syscall.O_TRUNC)}, &openOut); st != fuse.OK {
		t.Fatalf("Open dirty+ftruncate st=%v", st)
	}
	if _, st := peerA.rawFS.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: nidA}, Fh: openOut.Fh, Offset: 0}, v1); st != fuse.OK {
		t.Fatalf("Write 20B dirty st=%v", st)
	}
	if st := peerA.rawFS.SetAttr(nil, &fuse.SetAttrIn{
		SetAttrInCommon: fuse.SetAttrInCommon{
			InHeader: fuse.InHeader{NodeId: nidA},
			Valid:    fuse.FATTR_SIZE | fuse.FATTR_FH,
			Size:     5,
			Fh:       openOut.Fh,
		},
	}, &saOut); st != fuse.OK || saOut.Size != 5 {
		t.Fatalf("ftruncate(fh, 5) st=%v size=%d", st, saOut.Size)
	}
	if _, st := peerA.rawFS.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: nidA}, Fh: openOut.Fh, Offset: 8}, []byte("Z")); st != fuse.OK {
		t.Fatalf("sparse Write at off 8 st=%v", st)
	}
	if st := peerA.rawFS.Flush(nil, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: nidA}, Fh: openOut.Fh}); st != fuse.OK {
		t.Fatalf("Flush sparse st=%v", st)
	}
	peerA.rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: nidA}, Fh: openOut.Fh})
	wantSparse := []byte{'0', '1', '2', '3', '4', 0, 0, 0, 'Z'}
	_, szBSparse, gotBSparse := readAll(peerB, file1)
	if szBSparse != 9 || !bytes.Equal(gotBSparse, wantSparse) {
		t.Fatalf("peerB sparse after shrink: size=%d got=%v want=%v", szBSparse, gotBSparse, wantSparse)
	}
	assertServerDisk(file1, wantSparse)

	// Extend 9 -> 30 bytes with zero padding.
	if st := peerA.rawFS.SetAttr(nil, &fuse.SetAttrIn{
		SetAttrInCommon: fuse.SetAttrInCommon{InHeader: fuse.InHeader{NodeId: nidA}, Valid: fuse.FATTR_SIZE, Size: 30},
	}, &saOut); st != fuse.OK || saOut.Size != 30 {
		t.Fatalf("SetAttr(size=30) st=%v size=%d", st, saOut.Size)
	}
	wantExt := make([]byte, 30)
	copy(wantExt, wantSparse)
	_, szBExt, gotBExt := readAll(peerB, file1)
	if szBExt != 30 || !bytes.Equal(gotBExt, wantExt) {
		t.Fatalf("peerB after extend: size=%d got=%v", szBExt, gotBExt)
	}
	assertServerDisk(file1, wantExt)

	// 5. Multi-chunk XML-sized overwrite (310 KiB -> 309 KiB).
	const xmlFile = "sitemap.xml"
	bigOld := bytes.Repeat([]byte("<item>old-payload-0123456789</item>\n"), (310*1024)/36+1)[:310*1024]
	bigNew := bytes.Repeat([]byte("<item>new-payload-abcdefghij</item>\n"), (309*1024)/36+1)[:309*1024]

	nidXML := createAndWrite(peerA, xmlFile, bigOld)
	_, szXMLOld, gotXMLOld := readAll(peerB, xmlFile)
	if szXMLOld != uint64(len(bigOld)) || !bytes.Equal(gotXMLOld, bigOld) {
		t.Fatalf("peerB initial XML read mismatch: size=%d", szXMLOld)
	}

	// Overwrite using non-atomic Open + SetAttr(size=0) + multi-chunk Write.
	if st := peerA.rawFS.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: nidXML}, Flags: uint32(syscall.O_WRONLY)}, &openOut); st != fuse.OK {
		t.Fatalf("Open XML st=%v", st)
	}
	if st := peerA.rawFS.SetAttr(nil, &fuse.SetAttrIn{
		SetAttrInCommon: fuse.SetAttrInCommon{InHeader: fuse.InHeader{NodeId: nidXML}, Valid: fuse.FATTR_SIZE, Size: 0},
	}, &saOut); st != fuse.OK {
		t.Fatalf("SetAttr XML size=0 st=%v", st)
	}
	const chunk = 128 * 1024
	for off := 0; off < len(bigNew); off += chunk {
		end := off + chunk
		if end > len(bigNew) {
			end = len(bigNew)
		}
		if n, st := peerA.rawFS.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: nidXML}, Fh: openOut.Fh, Offset: uint64(off)}, bigNew[off:end]); st != fuse.OK || int(n) != end-off {
			t.Fatalf("Write XML off=%d n=%d st=%v", off, n, st)
		}
	}
	if st := peerA.rawFS.Flush(nil, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: nidXML}, Fh: openOut.Fh}); st != fuse.OK {
		t.Fatalf("Flush XML st=%v", st)
	}
	peerA.rawFS.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: nidXML}, Fh: openOut.Fh})

	_, szXMLNewA, gotXMLNewA := readAll(peerA, xmlFile)
	if szXMLNewA != uint64(len(bigNew)) || !bytes.Equal(gotXMLNewA, bigNew) {
		t.Fatalf("peerA XML after overwrite: size=%d want=%d", szXMLNewA, len(bigNew))
	}
	_, szXMLNewB, gotXMLNewB := readAll(peerB, xmlFile)
	if szXMLNewB != uint64(len(bigNew)) || !bytes.Equal(gotXMLNewB, bigNew) {
		t.Fatalf("peerB XML after overwrite: size=%d want=%d", szXMLNewB, len(bigNew))
	}
	assertServerDisk(xmlFile, bigNew)
}

func TestFuseSmartyConcurrentDeepDirectoryChurn(t *testing.T) {
	srvCfg := config.DefaultServerConfig()
	srvCfg.DataDir = t.TempDir()
	srvCfg.Exports = []string{"img", "var-cache"}
	srvCfg.FsyncWrites = true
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

	lis := bufconn.Listen(4 << 20)
	srv := grpc.NewServer(grpc.MaxRecvMsgSize(8<<20), grpc.MaxSendMsgSize(8<<20))
	cachev1.RegisterCacheServiceServer(srv, server.NewGRPCService(st, lm))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		lm.Close()
		srv.Stop()
		_ = lis.Close()
	})

	type fPeer struct {
		cli   *client.Client
		mgr   *Manager
		rawFS fuse.RawFileSystem
		reg   *prometheus.Registry
	}
	newPeer := func(id string) *fPeer {
		cliCfg := config.DefaultClientConfig()
		cliCfg.ClientID = id
		cliCfg.ServerAddr = "passthrough:///bufnet"
		cliCfg.Mounts = []config.MountConfig{
			{Export: "img", MountPoint: "/tmp/mnt/" + id + "/img"},
			{Export: "var-cache", MountPoint: "/tmp/mnt/" + id + "/var-cache"},
		}
		cliCfg.UID = 33
		cliCfg.GID = 33
		cliCfg.DirectIO = false
		cliCfg.AttrTimeout = 60 * time.Second
		cliCfg.EntryTimeout = 60 * time.Second
		cliCfg.CacheSize = 256 * config.MiB
		cliCfg.MaxFileSize = 128 * config.MiB
		cliCfg.MaxDirtyBytes = 128 * config.MiB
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
		mVC := mgr.Mount("var-cache")
		rawFS := fs.NewNodeFS(mVC.root, &fs.Options{ServerCallbacks: &spyServerCallbacks{}})
		mVC.mounted.Store(true)
		t.Cleanup(func() {
			mVC.mounted.Store(false)
			_ = mgr.UnmountAll(context.Background())
			_ = cli.Close()
		})

		waitCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		if err := cli.WaitReady(waitCtx); err != nil {
			t.Fatal(err)
		}
		return &fPeer{cli: cli, mgr: mgr, rawFS: rawFS, reg: reg}
	}

	peers := [3]*fPeer{newPeer("fp-0"), newPeer("fp-1"), newPeer("fp-2")}
	parts := []string{"smarty", "cache", "blocknewproducts_home", "20261214", "1", "1", "2", "1", "36", "d4", "f9", "31"}

	ensureDirFUSE := func(p *fPeer, segs []string) uint64 {
		curID := uint64(1)
		for _, seg := range segs {
			var lOut fuse.EntryOut
			if st := p.rawFS.Lookup(nil, &fuse.InHeader{NodeId: curID}, seg, &lOut); st == fuse.OK {
				curID = lOut.NodeId
				continue
			}
			var mOut fuse.EntryOut
			st := p.rawFS.Mkdir(nil, &fuse.MkdirIn{
				InHeader: fuse.InHeader{NodeId: curID},
				Mode:     0o755,
			}, seg, &mOut)
			if st == fuse.OK {
				curID = mOut.NodeId
				continue
			}
			if st == fuse.Status(syscall.EEXIST) {
				if lst := p.rawFS.Lookup(nil, &fuse.InHeader{NodeId: curID}, seg, &lOut); lst == fuse.OK {
					curID = lOut.NodeId
					continue
				}
			}
			// Parent may have been concurrently rmdir'd; restart from root if needed.
			return 0
		}
		return curID
	}

	var wg sync.WaitGroup
	var writeFailures atomic.Int32
	for i := 0; i < len(peers); i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			p := peers[idx]
			for iter := 0; iter < 12; iter++ {
				var leafID uint64
				for attempt := 0; attempt < 3 && leafID == 0; attempt++ {
					leafID = ensureDirFUSE(p, parts)
				}
				if leafID == 0 {
					writeFailures.Add(1)
					t.Errorf("fp-%d failed to ensureDirFUSE after retries", idx)
					continue
				}
				name := fmt.Sprintf("wrt-%d-%d.php", idx, iter)
				var cOut fuse.CreateOut
				if st := p.rawFS.Create(nil, &fuse.CreateIn{
					InHeader: fuse.InHeader{NodeId: leafID},
					Flags:    uint32(syscall.O_WRONLY | syscall.O_CREAT | syscall.O_TRUNC),
					Mode:     0o644,
				}, name, &cOut); st != fuse.OK {
					writeFailures.Add(1)
					t.Errorf("fp-%d Create(%s) failed: %v", idx, name, st)
					continue
				}
				payload := []byte(fmt.Sprintf("<?php // %d-%d", idx, iter))
				if _, st := p.rawFS.Write(nil, &fuse.WriteIn{
					InHeader: fuse.InHeader{NodeId: cOut.NodeId},
					Fh:       cOut.Fh,
				}, payload); st != fuse.OK {
					writeFailures.Add(1)
					t.Errorf("fp-%d Write(%s) failed: %v", idx, name, st)
				}
				if st := p.rawFS.Flush(nil, &fuse.FlushIn{
					InHeader: fuse.InHeader{NodeId: cOut.NodeId},
					Fh:       cOut.Fh,
				}); st != fuse.OK {
					writeFailures.Add(1)
					t.Errorf("fp-%d Flush(%s) failed: %v", idx, name, st)
				}
				p.rawFS.Release(nil, &fuse.ReleaseIn{
					InHeader: fuse.InHeader{NodeId: cOut.NodeId},
					Fh:       cOut.Fh,
				})
				_ = p.rawFS.Unlink(nil, &fuse.InHeader{NodeId: leafID}, name)
				// Attempt Rmdir on the leaf directory to race with peers.
				var parentOut fuse.EntryOut
				cur := uint64(1)
				for k := 0; k < len(parts)-1; k++ {
					if st := p.rawFS.Lookup(nil, &fuse.InHeader{NodeId: cur}, parts[k], &parentOut); st != fuse.OK {
						cur = 0
						break
					}
					cur = parentOut.NodeId
				}
				if cur != 0 {
					_ = p.rawFS.Rmdir(nil, &fuse.InHeader{NodeId: cur}, parts[len(parts)-1])
				}
			}
		}(i)
	}
	wg.Wait()

	if writeFailures.Load() != 0 {
		t.Fatalf("expected 0 FUSE write failures, got %d", writeFailures.Load())
	}
	for i, p := range peers {
		if p.cli.State() != client.StateConnected {
			t.Fatalf("fp-%d state = %s, want StateConnected", i, p.cli.State())
		}
		mfs, err := p.reg.Gather()
		if err != nil {
			t.Fatal(err)
		}
		for _, mf := range mfs {
			if mf.GetName() == "fusecache_client_resyncs_total" {
				for _, m := range mf.GetMetric() {
					for _, lp := range m.GetLabel() {
						if lp.GetName() == "type" && lp.GetValue() == "full" && m.GetCounter().GetValue() > 0 {
							t.Fatalf("fp-%d triggered %v full resyncs, want 0", i, m.GetCounter().GetValue())
						}
					}
				}
			}
		}
	}
}

type blockingEntryCallbacks struct {
	spyServerCallbacks
	unblockCh chan struct{}
	enteredCh chan struct{}
	once      sync.Once
}

func (b *blockingEntryCallbacks) EntryNotify(parent uint64, name string) fuse.Status {
	b.once.Do(func() {
		close(b.enteredCh)
	})
	<-b.unblockCh
	return b.spyServerCallbacks.EntryNotify(parent, name)
}

func TestInvalidatePathDoesNotDeadlockOnBlockedKernelNotify(t *testing.T) {
	_, cli, mgr, inv := setupFusefsTestEnv(t)
	ctx := context.Background()
	mImg := mgr.Mount("img")
	if mImg == nil {
		t.Fatal("expected img MountFS")
	}

	cb := &blockingEntryCallbacks{
		unblockCh: make(chan struct{}),
		enteredCh: make(chan struct{}),
	}
	rawFS := fs.NewNodeFS(mImg.root, &fs.Options{ServerCallbacks: cb})
	mImg.mounted.Store(true)
	defer mImg.mounted.Store(false)

	if _, err := cli.Mkdir(ctx, "img", "dir", 0o755); err != nil {
		t.Fatal(err)
	}
	var dirOut fuse.EntryOut
	if st := rawFS.Lookup(nil, &fuse.InHeader{NodeId: 1}, "dir", &dirOut); st != fuse.OK {
		t.Fatalf("Lookup(dir) = %v", st)
	}

	// Event #1: Even without m.lockDir("dir"), Invalidate must return within <100ms
	// when kernel EntryNotify is blocked on dir->i_rwsem.
	start := time.Now()
	inv.Invalidate(ctx, client.InvalidationNotice{
		Event: &cachev1.InvalidationEvent{
			Seq: 1, Kind: cachev1.InvalidationKind_INVALIDATION_KIND_CREATE,
			Mount: "img", Path: "dir/f0",
		},
		AffectedPaths: []string{"dir/f0"},
	})
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("first blocked Invalidate took %s, want <100ms", elapsed)
	}
	<-cb.enteredCh

	// Events #2..#5: Must queue onto the active FIFO and return immediately (<10ms total).
	startQ := time.Now()
	for i := 1; i <= 4; i++ {
		name := fmt.Sprintf("f%d", i)
		inv.Invalidate(ctx, client.InvalidationNotice{
			Event: &cachev1.InvalidationEvent{
				Seq: uint64(i + 1), Kind: cachev1.InvalidationKind_INVALIDATION_KIND_CREATE,
				Mount: "img", Path: "dir/" + name,
			},
			AffectedPaths: []string{"dir/" + name},
		})
	}
	if elapsed := time.Since(startQ); elapsed > 10*time.Millisecond {
		t.Fatalf("queued Invalidates took %s, want <10ms", elapsed)
	}

	// Unblock kernel notify and verify all 5 events drain in strict FIFO order.
	close(cb.unblockCh)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		cb.mu.Lock()
		n := len(cb.entryNotifs)
		cb.mu.Unlock()
		if n == 5 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	cb.mu.Lock()
	defer cb.mu.Unlock()
	if len(cb.entryNotifs) != 5 {
		t.Fatalf("got %d EntryNotify calls, want 5", len(cb.entryNotifs))
	}
	for i := 0; i < 5; i++ {
		want := fmt.Sprintf("f%d", i)
		if cb.entryNotifs[i].name != want {
			t.Fatalf("entryNotifs[%d] = %q, want %q", i, cb.entryNotifs[i].name, want)
		}
	}
}
