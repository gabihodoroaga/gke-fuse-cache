package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	cachev1 "github.com/gabihodoroaga/gke-fuse-cache/api/proto/v1"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/config"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/metrics"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/server"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
)

type swappableServer struct {
	mu      sync.RWMutex
	cfg     *config.ServerConfig
	storage *server.Storage
	leases  *server.LeaseManager
	lis     *bufconn.Listener
	srv     *grpc.Server
}

func newSwappableServer(t *testing.T, dataDir string, streamOpts ...grpc.ServerOption) *swappableServer {
	t.Helper()
	cfg := config.DefaultServerConfig()
	cfg.DataDir = dataDir
	cfg.Exports = []string{"img", "var-cache"}
	cfg.FsyncWrites = false
	cfg.ListenAddr = "bufnet"
	cfg.InvalidationAckTimeout = 500 * time.Millisecond
	cfg.LeaseTTL = 2 * time.Second
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate server config: %v", err)
	}
	ss := &swappableServer{cfg: &cfg}
	ss.Start(t, streamOpts...)
	t.Cleanup(ss.Stop)
	return ss
}

func (s *swappableServer) Start(t *testing.T, serverOpts ...grpc.ServerOption) {
	t.Helper()
	ctx := context.Background()
	st, err := server.NewStorage(ctx, s.cfg, nil)
	if err != nil {
		t.Fatalf("NewStorage: %v", err)
	}
	lm := server.NewLeaseManager(s.cfg, st.MetaIndex().CurrentSeq(), nil)
	lm.Start(ctx)

	lis := bufconn.Listen(4 << 20)
	opts := append([]grpc.ServerOption{
		grpc.MaxRecvMsgSize(8 << 20),
		grpc.MaxSendMsgSize(8 << 20),
	}, serverOpts...)
	srv := grpc.NewServer(opts...)
	cachev1.RegisterCacheServiceServer(srv, server.NewGRPCService(st, lm))
	go func() {
		_ = srv.Serve(lis)
	}()

	s.mu.Lock()
	s.storage = st
	s.leases = lm
	s.lis = lis
	s.srv = srv
	s.mu.Unlock()
}

func (s *swappableServer) Stop() {
	s.mu.Lock()
	lm := s.leases
	lis := s.lis
	srv := s.srv
	s.leases = nil
	s.lis = nil
	s.srv = nil
	s.mu.Unlock()

	if lm != nil {
		lm.Close()
	}
	if lis != nil {
		_ = lis.Close()
	}
	if srv != nil {
		srv.Stop()
	}
}

func (s *swappableServer) Dialer() func(context.Context, string) (net.Conn, error) {
	return func(ctx context.Context, _ string) (net.Conn, error) {
		s.mu.RLock()
		lis := s.lis
		s.mu.RUnlock()
		if lis == nil {
			return nil, errors.New("server stopped")
		}
		return lis.DialContext(ctx)
	}
}

func startTestClient(t *testing.T, id string, ss *swappableServer, mutateCfg func(*config.ClientConfig), inv KernelInvalidator) *Client {
	t.Helper()
	cfg := config.DefaultClientConfig()
	cfg.ClientID = id
	cfg.ServerAddr = "passthrough:///bufnet"
	cfg.Mounts = []config.MountConfig{
		{Export: "img", MountPoint: "/mnt/fuse/img"},
		{Export: "var-cache", MountPoint: "/mnt/fuse/var-cache"},
	}
	cfg.RPCTimeout = 2 * time.Second
	cfg.HeartbeatInterval = 250 * time.Millisecond
	if mutateCfg != nil {
		mutateCfg(&cfg)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate client config: %v", err)
	}

	reg := prometheus.NewRegistry()
	m := metrics.NewClientMetrics(reg)
	cli, err := NewClient(&cfg, ClientOptions{
		DialOptions: []grpc.DialOption{
			grpc.WithContextDialer(ss.Dialer()),
		},
		Invalidator:         inv,
		Metrics:             m,
		ReconnectMinBackoff: 30 * time.Millisecond,
		ReconnectMaxBackoff: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if err := cli.Start(context.Background()); err != nil {
		t.Fatalf("Client.Start: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close() })

	waitCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := cli.WaitReady(waitCtx); err != nil {
		t.Fatalf("Client.WaitReady(%s): %v", id, err)
	}
	return cli
}

func TestLRUBudgetAndEviction(t *testing.T) {
	const capBytes = 1024 * 1024 // 1 MiB
	const itemSize = 100 * 1024  // 100 KiB
	lru := NewLRUCache(capBytes, nil)

	payload := bytes.Repeat([]byte("A"), itemSize)
	for i := 0; i < 15; i++ {
		ok := lru.Put("img", fmt.Sprintf("f%02d.jpg", i), uint64(i+1), 1, 1000, payload)
		if !ok {
			t.Fatalf("Put f%02d failed", i)
		}
	}

	if used := lru.UsedBytes(); used > capBytes {
		t.Fatalf("UsedBytes = %d, exceeds cap %d", used, capBytes)
	}
	if lru.Len() != 10 {
		t.Fatalf("Len = %d, want 10 (10 * 100KiB <= 1MiB)", lru.Len())
	}

	// Oldest 5 (f00..f04) evicted; f05..f14 retained.
	for i := 0; i < 5; i++ {
		if _, hit := lru.Get("img", fmt.Sprintf("f%02d.jpg", i), 1); hit {
			t.Fatalf("expected f%02d to be evicted", i)
		}
	}
	for i := 5; i < 15; i++ {
		if _, hit := lru.Get("img", fmt.Sprintf("f%02d.jpg", i), 1); !hit {
			t.Fatalf("expected f%02d to be cached", i)
		}
	}

	// Touch f05 so f06 becomes LRU, then insert f15 -> f06 must be evicted, f05 kept.
	if _, hit := lru.Get("img", "f05.jpg", 1); !hit {
		t.Fatal("expected f05 hit")
	}
	lru.Put("img", "f15.jpg", 16, 1, 1000, payload)
	if _, hit := lru.Get("img", "f06.jpg", 1); hit {
		t.Fatal("expected f06 to be evicted")
	}
	if _, hit := lru.Get("img", "f05.jpg", 1); !hit {
		t.Fatal("expected recently touched f05 to remain cached")
	}

	// Prefix eviction for directory rename.
	lru.Put("var-cache", "prod/a.php", 20, 1, 1000, []byte("a"))
	lru.Put("var-cache", "prod/sub/b.php", 21, 1, 1000, []byte("b"))
	lru.Put("var-cache", "staging/c.php", 22, 1, 1000, []byte("c"))
	lru.EvictPrefix("var-cache", "prod")
	if _, hit := lru.Get("var-cache", "prod/a.php", 1); hit {
		t.Fatal("expected prod/a.php evicted")
	}
	if _, hit := lru.Get("var-cache", "prod/sub/b.php", 1); hit {
		t.Fatal("expected prod/sub/b.php evicted")
	}
	if _, hit := lru.Get("var-cache", "staging/c.php", 1); !hit {
		t.Fatal("expected staging/c.php retained")
	}
}

func TestSingleflightMissCoalescing(t *testing.T) {
	dataDir := t.TempDir()
	imgDir := filepath.Join(dataDir, "img")
	if err := os.MkdirAll(imgDir, 0o755); err != nil {
		t.Fatal(err)
	}
	wantBytes := bytes.Repeat([]byte("banner-bytes-"), 512)
	if err := os.WriteFile(filepath.Join(imgDir, "banner.jpg"), wantBytes, 0o644); err != nil {
		t.Fatal(err)
	}

	var getFileCalls atomic.Int32
	ss := newSwappableServer(t, dataDir, grpc.StreamInterceptor(func(
		srv any,
		stream grpc.ServerStream,
		info *grpc.StreamServerInfo,
		handler grpc.StreamHandler,
	) error {
		if info.FullMethod == cachev1.CacheService_GetFile_FullMethodName {
			getFileCalls.Add(1)
			time.Sleep(50 * time.Millisecond)
		}
		return handler(srv, stream)
	}))

	cli := startTestClient(t, "c1", ss, nil, nil)

	const callers = 50
	var wg sync.WaitGroup
	errs := make(chan error, callers)
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, _, err := cli.ReadFile(context.Background(), "img", "banner.jpg")
			if err != nil {
				errs <- err
				return
			}
			if !bytes.Equal(got, wantBytes) {
				errs <- fmt.Errorf("byte mismatch: len=%d want=%d", len(got), len(wantBytes))
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	if got := getFileCalls.Load(); got != 1 {
		t.Fatalf("GetFile RPC count = %d, want 1 (singleflight coalescing)", got)
	}

	// Subsequent read must be served from LRU with 0 additional RPCs.
	got, _, err := cli.ReadFile(context.Background(), "img", "banner.jpg")
	if err != nil || !bytes.Equal(got, wantBytes) {
		t.Fatalf("second ReadFile: err=%v len=%d", err, len(got))
	}
	if got := getFileCalls.Load(); got != 1 {
		t.Fatalf("GetFile RPC count after warm hit = %d, want 1", got)
	}
}

func TestClientEnforces128MBBeforeRPC(t *testing.T) {
	var putCalls atomic.Int32
	var truncCalls atomic.Int32

	ss := newSwappableServer(t, t.TempDir(),
		grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			if info.FullMethod == cachev1.CacheService_Truncate_FullMethodName {
				truncCalls.Add(1)
			}
			return handler(ctx, req)
		}),
		grpc.StreamInterceptor(func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			if info.FullMethod == cachev1.CacheService_PutFile_FullMethodName {
				putCalls.Add(1)
			}
			return handler(srv, stream)
		}),
	)

	cli := startTestClient(t, "c1", ss, func(c *config.ClientConfig) {
		c.CacheSize = 256 * config.MiB
		c.MaxDirtyBytes = 256 * config.MiB
		c.MaxFileSize = 128 * config.MiB
	}, nil)

	oversized := make([]byte, 128*int(config.MiB)+1)
	_, err := cli.PutFile(context.Background(), "img", "huge.bin", oversized, 0o644, false, 0, false)
	if !errors.Is(err, syscall.EFBIG) {
		t.Fatalf("PutFile oversized err = %v, want syscall.EFBIG", err)
	}

	_, err = cli.Truncate(context.Background(), "img", "huge.bin", uint64(128*config.MiB+1))
	if !errors.Is(err, syscall.EFBIG) {
		t.Fatalf("Truncate oversized err = %v, want syscall.EFBIG", err)
	}

	if err := cli.AcquireDirtyBytes(int64(128*config.MiB) + 1); !errors.Is(err, syscall.EFBIG) {
		t.Fatalf("AcquireDirtyBytes oversized err = %v, want syscall.EFBIG", err)
	}

	if putCalls.Load() != 0 || truncCalls.Load() != 0 {
		t.Fatalf("expected 0 server RPCs, got PutFile=%d Truncate=%d", putCalls.Load(), truncCalls.Load())
	}
}

func TestFailFastAndStaleWhileDisconnected(t *testing.T) {
	dataDir := t.TempDir()
	imgDir := filepath.Join(dataDir, "img")
	if err := os.MkdirAll(imgDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(imgDir, "a.jpg"), []byte("v1-bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(imgDir, "b.jpg"), []byte("b-bytes"), 0o644); err != nil {
		t.Fatal(err)
	}

	ss := newSwappableServer(t, dataDir)
	cli := startTestClient(t, "c1", ss, func(c *config.ClientConfig) {
		c.RPCTimeout = 1 * time.Second
		c.HeartbeatInterval = 100 * time.Millisecond
	}, nil)

	// Warm a.jpg in LRU; leave b.jpg uncached.
	gotA, _, err := cli.ReadFile(context.Background(), "img", "a.jpg")
	if err != nil || string(gotA) != "v1-bytes" {
		t.Fatalf("warm ReadFile(a.jpg): got=%q err=%v", gotA, err)
	}

	// Kill server and wait for DISCONNECTED state.
	ss.Stop()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cli.State() == StateDisconnected {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if cli.State() != StateDisconnected {
		t.Fatalf("expected StateDisconnected, got %s", cli.State())
	}

	// 1. Cached read succeeds from RAM immediately (stale-while-disconnected).
	start := time.Now()
	gotA, _, err = cli.ReadFile(context.Background(), "img", "a.jpg")
	if err != nil || string(gotA) != "v1-bytes" || time.Since(start) > 20*time.Millisecond {
		t.Fatalf("stale-while-disconnected ReadFile(a.jpg): got=%q err=%v dur=%s", gotA, err, time.Since(start))
	}

	// 2. Cache miss fails fast.
	start = time.Now()
	if _, _, err := cli.ReadFile(context.Background(), "img", "b.jpg"); err == nil || time.Since(start) > 50*time.Millisecond {
		t.Fatalf("expected fast fail on cache miss, got err=%v dur=%s", err, time.Since(start))
	}

	// 3. Writes/mutations fail fast.
	start = time.Now()
	if _, err := cli.PutFile(context.Background(), "img", "c.jpg", []byte("x"), 0o644, false, 0, false); err == nil || time.Since(start) > 50*time.Millisecond {
		t.Fatalf("expected fast fail on PutFile, got err=%v dur=%s", err, time.Since(start))
	}
	if err := cli.Unlink(context.Background(), "img", "a.jpg"); err == nil {
		t.Fatal("expected fast fail on Unlink while disconnected")
	}

	// Modify a.jpg on disk and restart server (new server_instance_id).
	if err := os.WriteFile(filepath.Join(imgDir, "a.jpg"), []byte("v2-updated-bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	ss.Start(t)

	// Wait for automatic reconnect & full resync.
	reconnDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(reconnDeadline) {
		if cli.State() == StateConnected {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if cli.State() != StateConnected {
		t.Fatalf("client failed to reconnect, state=%s", cli.State())
	}

	gotA2, _, err := cli.ReadFile(context.Background(), "img", "a.jpg")
	if err != nil || string(gotA2) != "v2-updated-bytes" {
		t.Fatalf("after reconnect ReadFile(a.jpg): got=%q err=%v", gotA2, err)
	}
}

type orderTrackingInvalidator struct {
	delay  time.Duration
	mu     sync.Mutex
	doneAt time.Time
	calls  int
}

func (o *orderTrackingInvalidator) Invalidate(_ context.Context, _ InvalidationNotice) {
	if o.delay > 0 {
		time.Sleep(o.delay)
	}
	o.mu.Lock()
	o.doneAt = time.Now()
	o.calls++
	o.mu.Unlock()
}

func (o *orderTrackingInvalidator) InvalidateAll(_ context.Context, _ []string) {}

type ackCaptureStream struct {
	grpc.ServerStream
	onAck func(seq uint64, at time.Time)
}

func (a *ackCaptureStream) RecvMsg(m any) error {
	if err := a.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	if msg, ok := m.(*cachev1.WatchClientMsg); ok {
		if ack := msg.GetAck(); ack != nil {
			a.onAck(ack.Seq, time.Now())
		}
	}
	return nil
}

func TestKernelInvalidatorOrderedBeforeAck(t *testing.T) {
	var ackMu sync.Mutex
	var ackRecvAt time.Time

	ss := newSwappableServer(t, t.TempDir(), grpc.StreamInterceptor(func(
		srv any,
		stream grpc.ServerStream,
		info *grpc.StreamServerInfo,
		handler grpc.StreamHandler,
	) error {
		if info.FullMethod == cachev1.CacheService_Watch_FullMethodName {
			wrapped := &ackCaptureStream{
				ServerStream: stream,
				onAck: func(_ uint64, at time.Time) {
					ackMu.Lock()
					ackRecvAt = at
					ackMu.Unlock()
				},
			}
			return handler(srv, wrapped)
		}
		return handler(srv, stream)
	}))

	inv := &orderTrackingInvalidator{delay: 120 * time.Millisecond}
	c1 := startTestClient(t, "c1", ss, nil, nil)
	c2 := startTestClient(t, "c2", ss, nil, inv)
	_ = c2

	start := time.Now()
	if _, err := c1.PutFile(context.Background(), "img", "ordered.jpg", []byte("v1"), 0o644, false, 0, false); err != nil {
		t.Fatalf("PutFile: %v", err)
	}
	putDoneAt := time.Now()
	if elapsed := putDoneAt.Sub(start); elapsed < 110*time.Millisecond {
		t.Fatalf("PutFile took %s, expected >= 110ms waiting on c2 invalidator", elapsed)
	}

	inv.mu.Lock()
	invDoneAt := inv.doneAt
	calls := inv.calls
	inv.mu.Unlock()

	ackMu.Lock()
	ackAt := ackRecvAt
	ackMu.Unlock()

	if calls != 1 || invDoneAt.IsZero() || ackAt.IsZero() {
		t.Fatalf("unexpected timestamps: calls=%d invDone=%v ackAt=%v", calls, invDoneAt, ackAt)
	}
	if invDoneAt.After(ackAt) {
		t.Fatalf("kernel invalidator finished (%v) AFTER server received ACK (%v)", invDoneAt, ackAt)
	}
	if ackAt.After(putDoneAt) {
		t.Fatalf("server received ACK (%v) AFTER PutFile returned (%v)", ackAt, putDoneAt)
	}
}

func TestClientMultiPeerCoherencyAndDirectoryRename(t *testing.T) {
	ss := newSwappableServer(t, t.TempDir())
	c1 := startTestClient(t, "c1", ss, nil, nil)
	c2 := startTestClient(t, "c2", ss, nil, nil)

	ctx := context.Background()
	if _, err := c1.Mkdir(ctx, "var-cache", "prod", 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := c1.Mkdir(ctx, "var-cache", "prod/twig", 0o755); err != nil {
		t.Fatal(err)
	}
	phpBody := []byte("<?php echo 'compiled-template';")
	if _, err := c1.PutFile(ctx, "var-cache", "prod/twig/t.php", phpBody, 0o644, false, 0, false); err != nil {
		t.Fatal(err)
	}

	// Warm c2's LRU cache on prod/twig/t.php.
	got, _, err := c2.ReadFile(ctx, "var-cache", "prod/twig/t.php")
	if err != nil || !bytes.Equal(got, phpBody) {
		t.Fatalf("c2 ReadFile before rename: got=%q err=%v", got, err)
	}

	// c1 renames directory prod -> prod_old; c2 must see it immediately with 0ms sleep.
	if _, err := c1.Rename(ctx, "var-cache", "prod", "prod_old"); err != nil {
		t.Fatalf("c1 Rename dir: %v", err)
	}

	if _, err := c2.Lookup("var-cache", "prod/twig/t.php"); !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("expected ENOENT on old path, got %v", err)
	}
	gotMoved, _, err := c2.ReadFile(ctx, "var-cache", "prod_old/twig/t.php")
	if err != nil || !bytes.Equal(gotMoved, phpBody) {
		t.Fatalf("c2 ReadFile moved path: got=%q err=%v", gotMoved, err)
	}
}
