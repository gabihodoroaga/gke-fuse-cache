package server

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cachev1 "github.com/gabihodoroaga/gke-fuse-cache/api/proto/v1"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/config"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

type testGRPCEnv struct {
	cfg     *config.ServerConfig
	storage *Storage
	leases  *LeaseManager
	metrics *metrics.ServerMetrics
	lis     *bufconn.Listener
	srv     *grpc.Server
	cancel  context.CancelFunc
}

func startTestGRPCServer(t *testing.T, mutateCfg func(*config.ServerConfig)) *testGRPCEnv {
	t.Helper()
	cfg := config.DefaultServerConfig()
	cfg.DataDir = t.TempDir()
	cfg.Exports = []string{"img", "var-cache"}
	cfg.FsyncWrites = false
	cfg.ListenAddr = "bufnet"
	if mutateCfg != nil {
		mutateCfg(&cfg)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate config: %v", err)
	}
	return startTestGRPCServerWithConfig(t, &cfg)
}

func startTestGRPCServerWithConfig(t *testing.T, cfg *config.ServerConfig) *testGRPCEnv {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	reg := prometheus.NewRegistry()
	m := metrics.NewServerMetrics(reg)

	st, err := NewStorage(ctx, cfg, m)
	if err != nil {
		cancel()
		t.Fatalf("NewStorage: %v", err)
	}
	lm := NewLeaseManager(cfg, st.MetaIndex().CurrentSeq(), m)
	lm.Start(ctx)

	lis := bufconn.Listen(2 << 20)
	srv := grpc.NewServer()
	cachev1.RegisterCacheServiceServer(srv, NewGRPCService(st, lm))
	go func() {
		_ = srv.Serve(lis)
	}()

	env := &testGRPCEnv{
		cfg:     cfg,
		storage: st,
		leases:  lm,
		metrics: m,
		lis:     lis,
		srv:     srv,
		cancel:  cancel,
	}
	t.Cleanup(env.Close)
	return env
}

func (e *testGRPCEnv) Close() {
	e.leases.Close()
	e.srv.GracefulStop()
	_ = e.lis.Close()
	e.cancel()
}

func (e *testGRPCEnv) Dial(t *testing.T) (cachev1.CacheServiceClient, *grpc.ClientConn) {
	t.Helper()
	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return e.lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return cachev1.NewCacheServiceClient(conn), conn
}

type mockPeer struct {
	sessionID        string
	serverInstanceID string
	currentSeq       uint64
	replayCount      uint64
	stream           cachev1.CacheService_WatchClient
	cancel           context.CancelFunc

	mu     sync.Mutex
	events []*cachev1.InvalidationEvent
	errCh  chan error
}

func connectMockPeer(
	t *testing.T,
	client cachev1.CacheServiceClient,
	clientID string,
	mounts []string,
	prevInstanceID string,
	lastSeq uint64,
	ackDelay time.Duration,
	onEvent func(*cachev1.InvalidationEvent),
	autoAck bool,
) (*mockPeer, *cachev1.FullResyncRequired) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	stream, err := client.Watch(ctx)
	if err != nil {
		cancel()
		t.Fatalf("Watch(%s): %v", clientID, err)
	}
	if err := stream.Send(&cachev1.WatchClientMsg{
		Payload: &cachev1.WatchClientMsg_Register{
			Register: &cachev1.RegisterRequest{
				ClientId:             clientID,
				Mounts:               mounts,
				PrevServerInstanceId: prevInstanceID,
				LastSeq:              lastSeq,
			},
		},
	}); err != nil {
		cancel()
		t.Fatalf("Send Register(%s): %v", clientID, err)
	}

	first, err := stream.Recv()
	if err != nil {
		cancel()
		t.Fatalf("Recv Registered(%s): %v", clientID, err)
	}
	if fr := first.GetFullResync(); fr != nil {
		cancel()
		return nil, fr
	}
	reg := first.GetRegistered()
	if reg == nil {
		cancel()
		t.Fatalf("expected RegisteredResponse, got %v", first)
	}

	p := &mockPeer{
		sessionID:        reg.SessionId,
		serverInstanceID: reg.ServerInstanceId,
		currentSeq:       reg.CurrentSeq,
		replayCount:      reg.ReplayCount,
		stream:           stream,
		cancel:           cancel,
		errCh:            make(chan error, 1),
	}

	go func() {
		for {
			msg, err := stream.Recv()
			if err != nil {
				p.errCh <- err
				return
			}
			ev := msg.GetEvent()
			if ev == nil {
				continue
			}
			p.mu.Lock()
			p.events = append(p.events, ev)
			p.mu.Unlock()

			if ackDelay > 0 {
				time.Sleep(ackDelay)
			}
			if onEvent != nil {
				onEvent(ev)
			}
			if autoAck {
				_ = stream.Send(&cachev1.WatchClientMsg{
					Payload: &cachev1.WatchClientMsg_Ack{
						Ack: &cachev1.InvalidationAck{
							SessionId: p.sessionID,
							Seq:       ev.Seq,
						},
					},
				})
			}
		}
	}()

	return p, nil
}

func (p *mockPeer) Events() []*cachev1.InvalidationEvent {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]*cachev1.InvalidationEvent, len(p.events))
	copy(out, p.events)
	return out
}

func (p *mockPeer) Close() {
	p.cancel()
}

func putFileRPC(ctx context.Context, client cachev1.CacheServiceClient, sessionID, mount, path string, data []byte) (*cachev1.PutFileResponse, error) {
	stream, err := client.PutFile(ctx)
	if err != nil {
		return nil, err
	}
	if err := stream.Send(&cachev1.PutFileChunk{
		Payload: &cachev1.PutFileChunk_Header{
			Header: &cachev1.PutFileHeader{
				SessionId:    sessionID,
				Mount:        mount,
				Path:         path,
				Mode:         0o644,
				ExpectedSize: uint64(len(data)),
			},
		},
	}); err != nil {
		return nil, err
	}
	if len(data) > 0 {
		if err := stream.Send(&cachev1.PutFileChunk{
			Payload: &cachev1.PutFileChunk_Data{Data: data},
		}); err != nil {
			return nil, err
		}
	}
	return stream.CloseAndRecv()
}

func TestStrictSyncBarrierAllPeers(t *testing.T) {
	env := startTestGRPCServer(t, func(c *config.ServerConfig) {
		c.InvalidationAckTimeout = 2 * time.Second
		c.LeaseTTL = 10 * time.Second
	})
	client, _ := env.Dial(t)

	var peer7Acked atomic.Bool
	peers := make([]*mockPeer, 10)
	for i := 0; i < 10; i++ {
		var delay time.Duration
		var hook func(*cachev1.InvalidationEvent)
		if i == 6 { // Peer #7 (0-indexed 6)
			delay = 160 * time.Millisecond
			hook = func(*cachev1.InvalidationEvent) {
				peer7Acked.Store(true)
			}
		}
		p, fr := connectMockPeer(t, client, fmt.Sprintf("pod-%d", i+1), nil, "", 0, delay, hook, true)
		if fr != nil {
			t.Fatalf("unexpected FullResync: %+v", fr)
		}
		defer p.Close()
		peers[i] = p
	}

	ctx := context.Background()
	origin := peers[0].sessionID

	mutations := []struct {
		name string
		fn   func() error
	}{
		{"Mkdir", func() error {
			_, err := client.Mkdir(ctx, &cachev1.MkdirRequest{SessionId: origin, Mount: "img", Path: "dir1", Mode: 0o755})
			return err
		}},
		{"CreateFile", func() error {
			_, err := client.CreateFile(ctx, &cachev1.CreateFileRequest{SessionId: origin, Mount: "img", Path: "dir1/a.jpg", Mode: 0o644, Exclusive: true})
			return err
		}},
		{"PutFile", func() error {
			_, err := putFileRPC(ctx, client, origin, "img", "dir1/a.jpg", []byte("hello-world"))
			return err
		}},
		{"SetAttr", func() error {
			_, err := client.SetAttr(ctx, &cachev1.SetAttrRequest{SessionId: origin, Mount: "img", Path: "dir1/a.jpg", SetMode: true, Mode: 0o640})
			return err
		}},
		{"Truncate", func() error {
			_, err := client.Truncate(ctx, &cachev1.TruncateRequest{SessionId: origin, Mount: "img", Path: "dir1/a.jpg", Size: 5})
			return err
		}},
		{"Rename", func() error {
			_, err := client.Rename(ctx, &cachev1.RenameRequest{SessionId: origin, Mount: "img", OldPath: "dir1/a.jpg", NewPath: "dir1/b.jpg"})
			return err
		}},
		{"Symlink", func() error {
			_, err := client.Symlink(ctx, &cachev1.SymlinkRequest{SessionId: origin, Mount: "img", Path: "dir1/link.jpg", Target: "b.jpg"})
			return err
		}},
		{"Unlink_link", func() error {
			_, err := client.Unlink(ctx, &cachev1.UnlinkRequest{SessionId: origin, Mount: "img", Path: "dir1/link.jpg"})
			return err
		}},
		{"Unlink_file", func() error {
			_, err := client.Unlink(ctx, &cachev1.UnlinkRequest{SessionId: origin, Mount: "img", Path: "dir1/b.jpg"})
			return err
		}},
		{"Rmdir", func() error {
			_, err := client.Rmdir(ctx, &cachev1.RmdirRequest{SessionId: origin, Mount: "img", Path: "dir1"})
			return err
		}},
	}

	for _, m := range mutations {
		peer7Acked.Store(false)
		start := time.Now()
		if err := m.fn(); err != nil {
			t.Fatalf("%s failed: %v", m.name, err)
		}
		elapsed := time.Since(start)
		if elapsed < 150*time.Millisecond {
			t.Fatalf("%s returned in %s (<150ms); barrier did not wait for Peer #7", m.name, elapsed)
		}
		if !peer7Acked.Load() {
			t.Fatalf("%s returned before Peer #7 sent ACK", m.name)
		}
	}

	if got := len(peers[0].Events()); got != 0 {
		t.Fatalf("origin Client #1 should not receive its own events, got %d", got)
	}
	if got := len(peers[6].Events()); got != len(mutations) {
		t.Fatalf("Peer #7 received %d events, want %d", got, len(mutations))
	}
}

func TestHungPeerLeaseEviction(t *testing.T) {
	env := startTestGRPCServer(t, func(c *config.ServerConfig) {
		c.InvalidationAckTimeout = 300 * time.Millisecond
		c.LeaseTTL = 5 * time.Second
	})
	client, _ := env.Dial(t)

	peers := make([]*mockPeer, 5)
	for i := 0; i < 5; i++ {
		autoAck := i != 3 // Peer #4 (index 3) is frozen and never ACKs.
		p, _ := connectMockPeer(t, client, fmt.Sprintf("pod-%d", i+1), nil, "", 0, 0, nil, autoAck)
		defer p.Close()
		peers[i] = p
	}

	ctx := context.Background()
	start := time.Now()
	if _, err := putFileRPC(ctx, client, peers[0].sessionID, "img", "first.jpg", []byte("v1")); err != nil {
		t.Fatalf("PutFile #1 failed: %v", err)
	}
	elapsed := time.Since(start)
	if elapsed < 270*time.Millisecond || elapsed > 800*time.Millisecond {
		t.Fatalf("PutFile #1 took %s, expected ~300ms", elapsed)
	}

	// Peer #4's Watch stream must be terminated by the server.
	select {
	case err := <-peers[3].errCh:
		if err == nil {
			t.Fatal("expected Peer #4 Watch stream error on eviction")
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for Peer #4 Watch stream termination")
	}

	if got := testutil.ToFloat64(env.metrics.LeaseEvictionsTotal.WithLabelValues("ack_timeout")); got != 1 {
		t.Fatalf("LeaseEvictionsTotal(ack_timeout) = %v, want 1", got)
	}

	// Follow-up PutFile should complete immediately without waiting for evicted Peer #4.
	start2 := time.Now()
	if _, err := putFileRPC(ctx, client, peers[0].sessionID, "img", "second.jpg", []byte("v2")); err != nil {
		t.Fatalf("PutFile #2 failed: %v", err)
	}
	if elapsed2 := time.Since(start2); elapsed2 > 50*time.Millisecond {
		t.Fatalf("PutFile #2 took %s, expected < 50ms after Peer #4 eviction", elapsed2)
	}
}

func TestHeartbeatTimeoutLeaseEviction(t *testing.T) {
	env := startTestGRPCServer(t, func(c *config.ServerConfig) {
		c.InvalidationAckTimeout = 100 * time.Millisecond
		c.LeaseTTL = 250 * time.Millisecond
	})
	client, _ := env.Dial(t)

	p, _ := connectMockPeer(t, client, "silent-pod", nil, "", 0, 0, nil, true)
	defer p.Close()

	select {
	case err := <-p.errCh:
		if err == nil {
			t.Fatal("expected Watch stream error on heartbeat timeout")
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for heartbeat lease eviction")
	}

	if got := testutil.ToFloat64(env.metrics.LeaseEvictionsTotal.WithLabelValues("heartbeat_timeout")); got != 1 {
		t.Fatalf("LeaseEvictionsTotal(heartbeat_timeout) = %v, want 1", got)
	}
}

func TestIncrementalReplayOnBriefDisconnect(t *testing.T) {
	env := startTestGRPCServer(t, func(c *config.ServerConfig) {
		c.InvalidationAckTimeout = 500 * time.Millisecond
		c.LeaseTTL = 5 * time.Second
		c.RingBufferSize = 100
	})
	client, _ := env.Dial(t)

	p1, _ := connectMockPeer(t, client, "pod-1", nil, "", 0, 0, nil, true)
	defer p1.Close()

	p2, _ := connectMockPeer(t, client, "pod-2", nil, "", 0, 0, nil, true)
	lastSeq := p2.currentSeq
	srvID := p2.serverInstanceID
	p2.Close()

	// Wait briefly for server to unregister p2 so barrier doesn't wait on it.
	time.Sleep(30 * time.Millisecond)

	ctx := context.Background()
	for i := 1; i <= 20; i++ {
		if _, err := putFileRPC(ctx, client, p1.sessionID, "img", fmt.Sprintf("f%02d.jpg", i), []byte("data")); err != nil {
			t.Fatalf("PutFile %d: %v", i, err)
		}
	}

	p2Reconn, fr := connectMockPeer(t, client, "pod-2", nil, srvID, lastSeq, 0, nil, true)
	if fr != nil {
		t.Fatalf("expected incremental replay, got FullResyncRequired: %+v", fr)
	}
	defer p2Reconn.Close()

	if p2Reconn.replayCount != 20 {
		t.Fatalf("ReplayCount = %d, want 20", p2Reconn.replayCount)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(p2Reconn.Events()) >= 20 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	evs := p2Reconn.Events()
	if len(evs) != 20 {
		t.Fatalf("received %d replayed events, want 20", len(evs))
	}
	for i, ev := range evs {
		wantSeq := lastSeq + uint64(i+1)
		if ev.Seq != wantSeq {
			t.Fatalf("replayed event[%d].Seq = %d, want %d", i, ev.Seq, wantSeq)
		}
	}

	// Live event #21 should also arrive seamlessly.
	if _, err := putFileRPC(ctx, client, p1.sessionID, "img", "f21.jpg", []byte("live")); err != nil {
		t.Fatalf("PutFile 21: %v", err)
	}
	evs = p2Reconn.Events()
	if len(evs) != 21 || evs[20].Seq != lastSeq+21 {
		t.Fatalf("expected 21st live event seq=%d, got len=%d", lastSeq+21, len(evs))
	}
}

func TestFullResyncOnServerRestartOrOverflow(t *testing.T) {
	t.Run("ServerRestart", func(t *testing.T) {
		dataDir := t.TempDir()
		cfg := config.DefaultServerConfig()
		cfg.DataDir = dataDir
		cfg.Exports = []string{"img"}
		cfg.FsyncWrites = false
		cfg.ListenAddr = "127.0.0.1:0"

		env1 := startTestGRPCServerWithConfig(t, &cfg)
		c1, conn1 := env1.Dial(t)
		p1, _ := connectMockPeer(t, c1, "pod-1", nil, "", 0, 0, nil, true)
		oldInstance := p1.serverInstanceID
		oldSeq := p1.currentSeq
		p1.Close()
		_ = conn1.Close()
		env1.Close()

		env2 := startTestGRPCServerWithConfig(t, &cfg)
		c2, _ := env2.Dial(t)
		p2, fr := connectMockPeer(t, c2, "pod-1", nil, oldInstance, oldSeq, 0, nil, true)
		if p2 != nil {
			p2.Close()
		}
		if fr == nil || fr.Reason != "server_instance_mismatch" {
			t.Fatalf("expected FullResyncRequired(server_instance_mismatch), got %+v", fr)
		}
	})

	t.Run("RingBufferOverflow", func(t *testing.T) {
		env := startTestGRPCServer(t, func(c *config.ServerConfig) {
			c.RingBufferSize = 10
			c.InvalidationAckTimeout = 300 * time.Millisecond
			c.LeaseTTL = 5 * time.Second
		})
		client, _ := env.Dial(t)

		p1, _ := connectMockPeer(t, client, "pod-1", nil, "", 0, 0, nil, true)
		defer p1.Close()

		p2, _ := connectMockPeer(t, client, "pod-2", nil, "", 0, 0, nil, true)
		srvID := p2.serverInstanceID
		lastSeq := p2.currentSeq
		p2.Close()
		time.Sleep(30 * time.Millisecond)

		ctx := context.Background()
		for i := 0; i < 15; i++ {
			if _, err := putFileRPC(ctx, client, p1.sessionID, "img", fmt.Sprintf("over-%d.jpg", i), []byte("x")); err != nil {
				t.Fatalf("PutFile %d: %v", i, err)
			}
		}

		p2Reconn, fr := connectMockPeer(t, client, "pod-2", nil, srvID, lastSeq, 0, nil, true)
		if p2Reconn != nil {
			p2Reconn.Close()
		}
		if fr == nil || fr.Reason != "ring_buffer_overflow" {
			t.Fatalf("expected FullResyncRequired(ring_buffer_overflow), got %+v", fr)
		}
	})
}

func TestBarrierChurnRace(t *testing.T) {
	env := startTestGRPCServer(t, func(c *config.ServerConfig) {
		c.InvalidationAckTimeout = 200 * time.Millisecond
		c.LeaseTTL = 2 * time.Second
		c.RingBufferSize = 512
	})
	client, _ := env.Dial(t)

	const workers = 20
	var wg sync.WaitGroup
	errs := make(chan error, workers*5)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			// Snapshot
			snapStream, err := client.GetSnapshot(ctx, &cachev1.GetSnapshotRequest{})
			if err != nil {
				errs <- fmt.Errorf("worker %d GetSnapshot: %w", id, err)
				return
			}
			for {
				if _, err := snapStream.Recv(); err == io.EOF {
					break
				} else if err != nil {
					errs <- fmt.Errorf("worker %d GetSnapshot Recv: %w", id, err)
					return
				}
			}

			// Watch + Heartbeat + ACK + Mutations
			wCtx, wCancel := context.WithCancel(ctx)
			defer wCancel()
			stream, err := client.Watch(wCtx)
			if err != nil {
				errs <- fmt.Errorf("worker %d Watch: %w", id, err)
				return
			}
			if err := stream.Send(&cachev1.WatchClientMsg{
				Payload: &cachev1.WatchClientMsg_Register{
					Register: &cachev1.RegisterRequest{ClientId: fmt.Sprintf("churn-%d", id)},
				},
			}); err != nil {
				errs <- fmt.Errorf("worker %d Register: %w", id, err)
				return
			}
			first, err := stream.Recv()
			if err != nil || first.GetRegistered() == nil {
				errs <- fmt.Errorf("worker %d Registered: %v %w", id, first, err)
				return
			}
			sessID := first.GetRegistered().SessionId

			var watchWg sync.WaitGroup
			watchWg.Add(1)
			go func() {
				defer watchWg.Done()
				for {
					msg, err := stream.Recv()
					if err != nil {
						return
					}
					if ev := msg.GetEvent(); ev != nil {
						_ = stream.Send(&cachev1.WatchClientMsg{
							Payload: &cachev1.WatchClientMsg_Ack{
								Ack: &cachev1.InvalidationAck{SessionId: sessID, Seq: ev.Seq},
							},
						})
					}
				}
			}()

			_ = stream.Send(&cachev1.WatchClientMsg{
				Payload: &cachev1.WatchClientMsg_Heartbeat{
					Heartbeat: &cachev1.HeartbeatRequest{SessionId: sessID, TimestampNs: time.Now().UnixNano()},
				},
			})

			for j := 0; j < 3; j++ {
				path := fmt.Sprintf("churn-%d-%d.jpg", id, j)
				if _, err := putFileRPC(ctx, client, sessID, "img", path, []byte("payload")); err != nil {
					errs <- fmt.Errorf("worker %d PutFile %d: %w", id, j, err)
					break
				}
			}

			wCancel()
			watchWg.Wait()
		}(w)
	}

	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}
