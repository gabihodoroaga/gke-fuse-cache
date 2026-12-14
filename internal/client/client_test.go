package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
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
	"github.com/gabihodoroaga/gke-fuse-cache/internal/logging"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/metrics"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/server"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/version"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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

type replayInterceptStream struct {
	grpc.ServerStream
	onRecv func(m any) error
	onSend func(m any) error
}

func (s *replayInterceptStream) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	if s.onRecv != nil {
		return s.onRecv(m)
	}
	return nil
}

func (s *replayInterceptStream) SendMsg(m any) error {
	if s.onSend != nil {
		if err := s.onSend(m); err != nil {
			return err
		}
	}
	return s.ServerStream.SendMsg(m)
}

func TestInterruptedIncrementalReplayPreservesLastSeq(t *testing.T) {
	var (
		mu              sync.Mutex
		c2WatchCount    int
		c2ReconnectSeqs []uint64
		allowReconnect  = make(chan struct{})
		ack1Received    = make(chan struct{})
		ack1Once        sync.Once
		c2InitialDone   = make(chan struct{})
		c2InitialOnce   sync.Once
	)

	ss := newSwappableServer(t, t.TempDir(), grpc.StreamInterceptor(func(
		srv any,
		stream grpc.ServerStream,
		info *grpc.StreamServerInfo,
		handler grpc.StreamHandler,
	) error {
		if info.FullMethod != cachev1.CacheService_Watch_FullMethodName {
			return handler(srv, stream)
		}

		var (
			clientID      string
			isReconnect   bool
			attempt       int
			sentReplayEvs int
		)
		wrapped := &replayInterceptStream{
			ServerStream: stream,
			onRecv: func(m any) error {
				msg, ok := m.(*cachev1.WatchClientMsg)
				if !ok {
					return nil
				}
				if reg := msg.GetRegister(); reg != nil {
					clientID = reg.ClientId
					if clientID == "c2" {
						mu.Lock()
						c2WatchCount++
						wc := c2WatchCount
						if wc == 1 {
							mu.Unlock()
							c2InitialOnce.Do(func() { close(c2InitialDone) })
						} else {
							isReconnect = true
							attempt = wc - 1
							c2ReconnectSeqs = append(c2ReconnectSeqs, reg.LastSeq)
							mu.Unlock()
							if attempt == 1 {
								<-allowReconnect
							}
						}
					}
				}
				if ack := msg.GetAck(); ack != nil && clientID == "c2" && isReconnect && attempt == 1 {
					ack1Once.Do(func() { close(ack1Received) })
				}
				return nil
			},
			onSend: func(m any) error {
				if clientID == "c2" && isReconnect && attempt == 1 {
					if sm, ok := m.(*cachev1.WatchServerMsg); ok && sm.GetEvent() != nil {
						sentReplayEvs++
						if sentReplayEvs == 2 {
							select {
							case <-ack1Received:
							case <-time.After(2 * time.Second):
								return status.Error(codes.DeadlineExceeded, "timed out waiting for ack1")
							}
							return status.Error(codes.Unavailable, "injected mid-replay disconnect")
						}
					}
				}
				return nil
			},
		}
		return handler(srv, wrapped)
	}))

	c1 := startTestClient(t, "c1", ss, nil, nil)
	c2 := startTestClient(t, "c2", ss, nil, nil)

	select {
	case <-c2InitialDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for c2 initial watch")
	}

	_, _, baseSeq := c2.currentSession()

	// Disconnect c2 while allowReconnect is still blocked, then perform 3 mutations on c1.
	c2.cancelActiveWatch()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if c2.State() == StateDisconnected || c2.State() == StateResyncing {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	ctx := context.Background()
	if _, err := c1.Mkdir(ctx, "var-cache", "releases", 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := c1.Mkdir(ctx, "var-cache", "releases/v1", 0o755); err != nil {
		t.Fatal(err)
	}
	wantBody := []byte("<?php echo 'ok';")
	if _, err := c1.PutFile(ctx, "var-cache", "releases/v1/app.php", wantBody, 0o644, false, 0, false); err != nil {
		t.Fatal(err)
	}

	// Unblock c2's first reconnect; it will receive/ack event 1 (baseSeq+1) and fail before event 2.
	close(allowReconnect)

	reconnDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(reconnDeadline) {
		mu.Lock()
		rc := c2WatchCount - 1
		mu.Unlock()
		if rc >= 2 && c2.State() == StateConnected {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if c2.State() != StateConnected {
		t.Fatalf("c2 did not recover to StateConnected, state=%s", c2.State())
	}

	mu.Lock()
	seqs := append([]uint64(nil), c2ReconnectSeqs...)
	mu.Unlock()
	if len(seqs) < 2 {
		t.Fatalf("expected at least 2 reconnect attempts, got %v", seqs)
	}
	if seqs[0] != baseSeq {
		t.Fatalf("first reconnect LastSeq = %d, want %d", seqs[0], baseSeq)
	}
	if seqs[1] != baseSeq+1 {
		t.Fatalf("second reconnect LastSeq = %d, want %d (must not skip un-replayed events)", seqs[1], baseSeq+1)
	}

	entries, err := c2.Readdir("var-cache", "releases")
	if err != nil || len(entries) != 1 || entries[0].Path != "releases/v1" {
		t.Fatalf("c2 Readdir(releases) = %+v, err=%v", entries, err)
	}
	gotBody, _, err := c2.ReadFile(ctx, "var-cache", "releases/v1/app.php")
	if err != nil || !bytes.Equal(gotBody, wantBody) {
		t.Fatalf("c2 ReadFile(app.php) = %q, err=%v", gotBody, err)
	}

	// Verify ReplayCount == 0 still advances lastSeq to regResp.CurrentSeq.
	cImg := startTestClient(t, "c-img", ss, func(c *config.ClientConfig) {
		c.Mounts = []config.MountConfig{{Export: "img", MountPoint: "/mnt/fuse/img"}}
	}, nil)
	_, _, imgBaseSeq := cImg.currentSession()
	cImg.cancelActiveWatch()
	if _, err := c1.PutFile(ctx, "var-cache", "other-mount.txt", []byte("x"), 0o644, false, 0, false); err != nil {
		t.Fatal(err)
	}
	imgDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(imgDeadline) {
		_, _, cur := cImg.currentSession()
		if cur > imgBaseSeq && cImg.State() == StateConnected {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	_, _, imgAfterSeq := cImg.currentSession()
	if imgAfterSeq <= imgBaseSeq {
		t.Fatalf("expected ReplayCount==0 reconnect to advance lastSeq past %d, got %d", imgBaseSeq, imgAfterSeq)
	}
}

func TestMetaMirrorUpsertRepairsMissingAncestorsAndGuardsSeq(t *testing.T) {
	m := NewMetaMirror([]string{"var-cache"})
	m.ReplaceSnapshot([]string{"var-cache"}, []*cachev1.MetaEntry{
		{Mount: "var-cache", Path: "", IsDir: true, Ino: 1, Mode: 0o755},
	})

	if ok := m.Upsert(&cachev1.MetaEntry{Mount: "var-cache", Path: "top", IsDir: true, Ino: 2, Mode: 0o755}); !ok {
		t.Fatal("expected top-level Upsert to succeed")
	}
	if ok := m.Upsert(&cachev1.MetaEntry{Mount: "var-cache", Path: "top/file.txt", IsDir: false, Ino: 3, Mode: 0o644}); !ok {
		t.Fatal("expected Upsert under existing dir to succeed")
	}
	// Parent is a regular file, not a dir.
	if ok := m.Upsert(&cachev1.MetaEntry{Mount: "var-cache", Path: "top/file.txt/bad", IsDir: false, Ino: 4, Mode: 0o644}); ok {
		t.Fatal("expected Upsert under non-dir parent to return false")
	}

	// Missing parent directory is synthesized in-place and reported in repairedAncestors.
	applied, repaired := m.UpsertAtSeq(&cachev1.MetaEntry{
		Mount: "var-cache", Path: "missing/sub", IsDir: true, Ino: 5, Mode: 0o755,
	}, 10)
	if !applied || len(repaired) != 1 || repaired[0] != "missing" {
		t.Fatalf("UpsertAtSeq missing parent = (applied=%v, repaired=%v), want (true, [missing])", applied, repaired)
	}
	anc, ok := m.Get("var-cache", "missing")
	if !ok || !anc.IsDir {
		t.Fatalf("expected synthesized parent missing dir, got %+v ok=%v", anc, ok)
	}
	if !m.HasSynthesizedEntries() {
		t.Fatal("expected HasSynthesizedEntries() == true")
	}

	// Authoritative UpsertAtSeq replaces synthesized placeholder cleanly.
	applied, repaired = m.UpsertAtSeq(&cachev1.MetaEntry{
		Mount: "var-cache", Path: "missing", IsDir: true, Ino: 50, Mode: 0o755,
	}, 9)
	if !applied || len(repaired) != 0 {
		t.Fatalf("authoritative parent upsert = (%v, %v)", applied, repaired)
	}
	if m.HasSynthesizedEntries() {
		t.Fatal("expected HasSynthesizedEntries() == false after authoritative parent upsert")
	}

	// Stale seq must not overwrite or remove newer entry.
	if applied, _ := m.UpsertAtSeq(&cachev1.MetaEntry{
		Mount: "var-cache", Path: "missing", IsDir: true, Ino: 99, Mode: 0o755,
	}, 5); applied {
		t.Fatal("expected stale UpsertAtSeq (seq=5 < 9) to be ignored")
	}
	if m.RemoveAtSeq("var-cache", "missing", 5) {
		t.Fatal("expected stale RemoveAtSeq (seq=5 < 9) to be ignored")
	}
	if got, ok := m.Get("var-cache", "missing"); !ok || got.Ino != 50 {
		t.Fatalf("expected missing to remain at ino=50, got %+v ok=%v", got, ok)
	}

	// RemoveAtSeq at newer seq succeeds and blocks stale out-of-order upsert.
	if !m.RemoveAtSeq("var-cache", "missing", 12) {
		t.Fatal("expected RemoveAtSeq (seq=12) to succeed")
	}
	if applied, _ := m.UpsertAtSeq(&cachev1.MetaEntry{
		Mount: "var-cache", Path: "missing", IsDir: true, Ino: 99, Mode: 0o755,
	}, 11); applied {
		t.Fatal("expected stale UpsertAtSeq (seq=11 < removedSeq=12) to be ignored")
	}
}

type resyncSpyInvalidator struct {
	invalidateAllCalls atomic.Int32
}

func (r *resyncSpyInvalidator) Invalidate(_ context.Context, _ InvalidationNotice) {}
func (r *resyncSpyInvalidator) InvalidateAll(_ context.Context, _ []string) {
	r.invalidateAllCalls.Add(1)
}

func TestClientMissingParentReconcilesWithoutFullResync(t *testing.T) {
	ss := newSwappableServer(t, t.TempDir())
	spy := &resyncSpyInvalidator{}
	c1 := startTestClient(t, "c1", ss, nil, nil)
	c2 := startTestClient(t, "c2", ss, nil, spy)

	ctx := context.Background()
	if _, err := c1.Mkdir(ctx, "var-cache", "missing_dir", 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := c1.PutFile(ctx, "var-cache", "missing_dir/sibling.txt", []byte("sib"), 0o644, false, 0, false); err != nil {
		t.Fatal(err)
	}

	// Simulate c2 having missed missing_dir's creation.
	c2.Meta().Remove("var-cache", "missing_dir/sibling.txt")
	c2.Meta().Remove("var-cache", "missing_dir")

	if _, err := c1.Mkdir(ctx, "var-cache", "missing_dir/sub", 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := c1.PutFile(ctx, "var-cache", "missing_dir/sub/file.txt", []byte("recovered"), 0o644, false, 0, false); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if !c2.Meta().HasSynthesizedEntries() {
			if _, err := c2.Lookup("var-cache", "missing_dir/sibling.txt"); err == nil {
				if _, err := c2.Lookup("var-cache", "missing_dir/sub/file.txt"); err == nil {
					break
				}
			}
		}
		time.Sleep(15 * time.Millisecond)
	}

	if spy.invalidateAllCalls.Load() != 0 {
		t.Fatalf("expected 0 full resyncs (InvalidateAll), got %d", spy.invalidateAllCalls.Load())
	}
	if c2.State() != StateConnected {
		t.Fatalf("expected c2 to remain StateConnected, got %s", c2.State())
	}
	entries, err := c2.Readdir("var-cache", "missing_dir")
	if err != nil || len(entries) != 2 {
		t.Fatalf("c2 Readdir(missing_dir) = %+v, err=%v; want 2 entries", entries, err)
	}
	got, _, err := c2.ReadFile(ctx, "var-cache", "missing_dir/sub/file.txt")
	if err != nil || string(got) != "recovered" {
		t.Fatalf("c2 ReadFile(missing_dir/sub/file.txt) = %q, err=%v", got, err)
	}
}

func TestSmartyConcurrentDeepMkdirCreateUnlinkRmdir(t *testing.T) {
	ss := newSwappableServer(t, t.TempDir())
	spies := [3]*resyncSpyInvalidator{{}, {}, {}}
	clients := [3]*Client{
		startTestClient(t, "pod-0", ss, nil, spies[0]),
		startTestClient(t, "pod-1", ss, nil, spies[1]),
		startTestClient(t, "pod-2", ss, nil, spies[2]),
	}

	var (
		logBuf     syncBuffer
		origLogger = slog.Default()
	)
	t.Cleanup(func() { slog.SetDefault(origLogger) })
	logging.InitDefault(&logBuf, nil)

	ctx := context.Background()
	parts := []string{"smarty", "cache", "blocknewproducts_home", "20261214", "1", "1", "2", "1", "36", "d4", "f9", "31"}

	var wg sync.WaitGroup
	var unexpectedErrs atomic.Int32
	for p := 0; p < len(clients); p++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			cli := clients[idx]
			for iter := 0; iter < 15; iter++ {
				cur := ""
				for _, seg := range parts {
					if cur == "" {
						cur = seg
					} else {
						cur = cur + "/" + seg
					}
					if _, err := cli.Mkdir(ctx, "var-cache", cur, 0o755); err != nil && !errors.Is(err, syscall.EEXIST) && !errors.Is(err, syscall.ENOENT) {
						unexpectedErrs.Add(1)
						t.Errorf("pod-%d Mkdir(%s): %v", idx, cur, err)
					}
				}
				filePath := fmt.Sprintf("%s/item-%d-%d.php", cur, idx, iter)
				payload := []byte(fmt.Sprintf("<?php return %d;", iter))
				if _, err := cli.PutFile(ctx, "var-cache", filePath, payload, 0o644, false, 0, false); err != nil && !errors.Is(err, syscall.ENOENT) {
					unexpectedErrs.Add(1)
					t.Errorf("pod-%d PutFile(%s): %v", idx, filePath, err)
				} else if err == nil {
					if got, _, rerr := cli.ReadFile(ctx, "var-cache", filePath); rerr == nil && !bytes.Equal(got, payload) {
						unexpectedErrs.Add(1)
						t.Errorf("pod-%d ReadFile(%s) mismatch: got=%q want=%q", idx, filePath, got, payload)
					}
					_ = cli.Unlink(ctx, "var-cache", filePath)
				}
				// Attempt bottom-up rmdir pruning on leaf dirs like Smarty cache clear.
				for d := len(parts); d >= 4; d-- {
					dirPath := fmt.Sprintf("%s", parts[0])
					for k := 1; k < d; k++ {
						dirPath += "/" + parts[k]
					}
					_ = cli.Rmdir(ctx, "var-cache", dirPath)
				}
			}
		}(p)
	}
	wg.Wait()

	if unexpectedErrs.Load() != 0 {
		t.Fatalf("unexpected errors during concurrent Smarty churn: %d", unexpectedErrs.Load())
	}
	for i, spy := range spies {
		if spy.invalidateAllCalls.Load() != 0 {
			t.Fatalf("pod-%d triggered %d full resyncs, want 0", i, spy.invalidateAllCalls.Load())
		}
		if clients[i].State() != StateConnected {
			t.Fatalf("pod-%d state = %s, want StateConnected", i, clients[i].State())
		}
	}

	logs := logBuf.String()
	if bytes.Contains([]byte(logs), []byte("forcing full resync")) {
		t.Fatalf("unexpected full resync warning in logs:\n%s", logs)
	}
	if bytes.Contains([]byte(logs), []byte("context canceled")) {
		t.Fatalf("unexpected context canceled disconnect in logs:\n%s", logs)
	}

	// Verify a single slow unary RPC DeadlineExceeded does not cancel the Watch stream.
	slowCtx, cancel := context.WithTimeout(ctx, time.Nanosecond)
	defer cancel()
	time.Sleep(time.Millisecond)
	_, err := clients[0].Mkdir(slowCtx, "var-cache", "slow-test", 0o755)
	if err == nil {
		t.Fatal("expected DeadlineExceeded error on expired caller ctx")
	}
	if clients[0].State() != StateConnected {
		t.Fatalf("expected client to remain StateConnected after unary timeout, got %s", clients[0].State())
	}
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestClientLogsServerVersionAfterConnect(t *testing.T) {
	origVer, origCommit := version.Version, version.Commit
	origLogger := slog.Default()
	t.Cleanup(func() {
		version.Version = origVer
		version.Commit = origCommit
		slog.SetDefault(origLogger)
	})

	version.Version = "1.0.3"
	version.Commit = "81e69ca"

	var logBuf syncBuffer
	logging.InitDefault(&logBuf, nil)

	ss := newSwappableServer(t, t.TempDir())
	cli := startTestClient(t, "c-ver", ss, nil, nil)

	gotVer, gotCommit := cli.ServerVersion()
	if gotVer != "1.0.3" || gotCommit != "81e69ca" {
		t.Fatalf("ServerVersion() = (%q, %q), want (1.0.3, 81e69ca)", gotVer, gotCommit)
	}

	var logs string
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		logs = logBuf.String()
		if bytes.Contains([]byte(logs), []byte(`"message":"fuse-client connected to cache-server"`)) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	for _, want := range []string{
		`"message":"fuse-client connected to cache-server"`,
		`"version":"1.0.3"`,
		`"commit":"81e69ca"`,
		`"server_version":"1.0.3"`,
		`"server_commit":"81e69ca"`,
	} {
		if !bytes.Contains([]byte(logs), []byte(want)) {
			t.Fatalf("expected log line containing %s, got:\n%s", want, logs)
		}
	}
}
