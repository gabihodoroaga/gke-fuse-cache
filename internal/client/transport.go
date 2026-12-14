package client

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	cachev1 "github.com/gabihodoroaga/gke-fuse-cache/api/proto/v1"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/config"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/metrics"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/version"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
)

const clientPutChunkSize = 1 << 20 // 1 MiB

// ConnState represents the client's fail-fast connection state machine.
type ConnState int32

const (
	StateInitSync     ConnState = 0
	StateConnected    ConnState = 1
	StateDisconnected ConnState = 2
	StateResyncing    ConnState = 3
)

func (s ConnState) String() string {
	switch s {
	case StateInitSync:
		return "init_sync"
	case StateConnected:
		return "connected"
	case StateDisconnected:
		return "disconnected"
	case StateResyncing:
		return "resyncing"
	default:
		return "unknown"
	}
}

// InvalidationNotice describes a server-pushed invalidation event and all
// mount-relative paths affected by it (including descendants on dir rename).
type InvalidationNotice struct {
	Event         *cachev1.InvalidationEvent
	AffectedPaths []string
}

// KernelInvalidator is implemented by the FUSE layer (Phase 4) to purge Linux
// kernel dentries/page caches prior to acknowledging an InvalidationEvent.
type KernelInvalidator interface {
	Invalidate(ctx context.Context, notice InvalidationNotice)
	InvalidateAll(ctx context.Context, mounts []string)
}

// ClientOptions configures optional dependencies and test hooks for Client.
type ClientOptions struct {
	DialOptions         []grpc.DialOption
	Invalidator         KernelInvalidator
	Metrics             *metrics.ClientMetrics
	ReconnectMinBackoff time.Duration
	ReconnectMaxBackoff time.Duration
}

var errNeedFullResync = errors.New("full resync required")

// Client is the fail-fast gRPC + in-memory cache data plane used by the FUSE daemon.
type Client struct {
	cfg         *config.ClientConfig
	opts        ClientOptions
	mountNames  []string
	lru         *LRUCache
	meta        *MetaMirror
	invalidator KernelInvalidator
	metrics     *metrics.ClientMetrics

	conn    *grpc.ClientConn
	rpc     cachev1.CacheServiceClient
	baseCtx context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup

	state           atomic.Int32
	ready           atomic.Bool
	forceFullResync atomic.Bool
	readyOnce       sync.Once
	readyCh         chan struct{}
	dirtyBytes      atomic.Int64

	sessMu           sync.RWMutex
	sessionID        string
	serverInstanceID string
	serverVersion    string
	serverCommit     string
	lastSeq          uint64
	watchCancel      context.CancelFunc
	watchSendMu      sync.Mutex

	reconcileMu      sync.Mutex
	reconcileRunning bool
	reconcilePending bool
}

// NewClient constructs a Client with unified LRU cache and pinned MetaMirror.
func NewClient(cfg *config.ClientConfig, opts ClientOptions) (*Client, error) {
	if cfg == nil {
		return nil, errors.New("client config is nil")
	}
	if opts.ReconnectMinBackoff <= 0 {
		opts.ReconnectMinBackoff = 100 * time.Millisecond
	}
	if opts.ReconnectMaxBackoff <= 0 {
		opts.ReconnectMaxBackoff = 5 * time.Second
	}
	if opts.ReconnectMaxBackoff < opts.ReconnectMinBackoff {
		opts.ReconnectMaxBackoff = opts.ReconnectMinBackoff
	}

	mounts := make([]string, len(cfg.Mounts))
	for i, m := range cfg.Mounts {
		mounts[i] = m.Export
	}

	c := &Client{
		cfg:         cfg,
		opts:        opts,
		mountNames:  mounts,
		lru:         NewLRUCache(int64(cfg.CacheSize), opts.Metrics),
		meta:        NewMetaMirror(mounts),
		invalidator: opts.Invalidator,
		metrics:     opts.Metrics,
		readyCh:     make(chan struct{}),
	}
	c.setState(StateInitSync)
	return c, nil
}

// Start dials the Cache Server and launches the background sync/watch supervisor.
func (c *Client) Start(ctx context.Context) error {
	dialOpts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(8<<20),
			grpc.MaxCallSendMsgSize(8<<20),
		),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                10 * time.Second,
			Timeout:             2 * time.Second,
			PermitWithoutStream: true,
		}),
	}
	dialOpts = append(dialOpts, c.opts.DialOptions...)

	conn, err := grpc.NewClient(c.cfg.ServerAddr, dialOpts...)
	if err != nil {
		return err
	}
	c.conn = conn
	c.rpc = cachev1.NewCacheServiceClient(conn)
	c.baseCtx, c.cancel = context.WithCancel(ctx)

	c.wg.Add(1)
	go c.superviseLoop()
	return nil
}

// Close stops all background loops and closes the underlying gRPC connection.
func (c *Client) Close() error {
	if c.cancel != nil {
		c.cancel()
	}
	c.cancelActiveWatch()
	c.wg.Wait()
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

// WaitReady blocks until initial sync completes or ctx is cancelled.
func (c *Client) WaitReady(ctx context.Context) error {
	select {
	case <-c.readyCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Ready reports whether initial sync has completed.
func (c *Client) Ready() bool {
	return c.ready.Load()
}

// State returns the current connection state.
func (c *Client) State() ConnState {
	return ConnState(c.state.Load())
}

// LRU returns the underlying unified LRU cache.
func (c *Client) LRU() *LRUCache {
	return c.lru
}

// Meta returns the underlying pinned metadata mirror.
func (c *Client) Meta() *MetaMirror {
	return c.meta
}

func (c *Client) setState(s ConnState) {
	c.state.Store(int32(s))
	if c.metrics != nil {
		c.metrics.ConnectionState.Set(float64(s))
	}
}

func (c *Client) currentSession() (sessionID, instanceID string, lastSeq uint64) {
	c.sessMu.RLock()
	sessionID = c.sessionID
	instanceID = c.serverInstanceID
	lastSeq = c.lastSeq
	c.sessMu.RUnlock()
	return
}

// ServerVersion returns the server version and short commit hash reported during
// the most recent Watch registration.
func (c *Client) ServerVersion() (ver, commit string) {
	c.sessMu.RLock()
	ver = c.serverVersion
	commit = c.serverCommit
	c.sessMu.RUnlock()
	return
}

func (c *Client) setLastSeq(seq uint64) {
	c.sessMu.Lock()
	if seq > c.lastSeq {
		c.lastSeq = seq
	}
	c.sessMu.Unlock()
}

func (c *Client) cancelActiveWatch() {
	c.sessMu.Lock()
	cancel := c.watchCancel
	c.watchCancel = nil
	c.sessMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (c *Client) markDisconnected() {
	c.setState(StateDisconnected)
	c.cancelActiveWatch()
}

func (c *Client) triggerFullResync() {
	c.forceFullResync.Store(true)
	if c.ready.Load() {
		c.setState(StateResyncing)
	}
	c.cancelActiveWatch()
}

func normalizeClientPath(p string) string {
	p = strings.TrimPrefix(p, "/")
	if p == "." {
		return ""
	}
	return p
}

func isTransportError(callerCtx context.Context, err error) bool {
	if err == nil {
		return false
	}
	// If the caller's own context was cancelled or expired, the server is not down.
	if callerCtx != nil && callerCtx.Err() != nil {
		return false
	}
	// Only treat codes.Unavailable as a transport disconnect. A single slow
	// unary RPC hitting RPCTimeout (codes.DeadlineExceeded) under fsync burst
	// load must not tear down a healthy Watch stream.
	return status.Code(err) == codes.Unavailable
}

func (c *Client) snapshotTimeout() time.Duration {
	t := c.cfg.RPCTimeout * 10
	if c.cfg.RPCTimeout >= time.Second {
		if t < 30*time.Second {
			t = 30 * time.Second
		}
		return t
	}
	if t < 2*time.Second {
		t = 2 * time.Second
	}
	return t
}

func (c *Client) rpcContext(callerCtx context.Context) (context.Context, context.CancelFunc) {
	parent := callerCtx
	if parent == nil {
		parent = c.baseCtx
	}
	ctx, cancel := context.WithTimeout(parent, c.cfg.RPCTimeout)
	stop := context.AfterFunc(c.baseCtx, cancel)
	return ctx, func() {
		stop()
		cancel()
	}
}

func (c *Client) scheduleIncrementalReconcile() {
	c.reconcileMu.Lock()
	if c.reconcileRunning {
		c.reconcilePending = true
		c.reconcileMu.Unlock()
		return
	}
	c.reconcileRunning = true
	c.reconcilePending = false
	c.reconcileMu.Unlock()

	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		for {
			// Give in-flight unary responses / Watch events a brief window to
			// replace synthesized ancestors with zero RPCs.
			timer := time.NewTimer(50 * time.Millisecond)
			select {
			case <-c.baseCtx.Done():
				timer.Stop()
				c.reconcileMu.Lock()
				c.reconcileRunning = false
				c.reconcilePending = false
				c.reconcileMu.Unlock()
				return
			case <-timer.C:
			}

			if c.meta.HasSynthesizedEntries() {
				snapInstanceID, snapSeq, entries, err := c.fetchSnapshot()
				if err == nil {
					_, prevInstanceID, _ := c.currentSession()
					if prevInstanceID == "" || prevInstanceID == snapInstanceID {
						changed := c.meta.MergeSnapshot(c.mountNames, snapSeq, entries)
						for m, paths := range changed {
							for _, p := range paths {
								c.lru.Delete(m, p)
								if c.invalidator != nil {
									c.invalidator.Invalidate(c.baseCtx, InvalidationNotice{
										Event: &cachev1.InvalidationEvent{
											Seq:   snapSeq,
											Kind:  cachev1.InvalidationKind_INVALIDATION_KIND_SETATTR,
											Mount: m,
											Path:  p,
										},
										AffectedPaths: []string{p},
									})
								}
							}
						}
					}
				}
			}

			c.reconcileMu.Lock()
			if !c.reconcilePending || c.baseCtx.Err() != nil {
				c.reconcileRunning = false
				c.reconcilePending = false
				c.reconcileMu.Unlock()
				return
			}
			c.reconcilePending = false
			c.reconcileMu.Unlock()
		}
	}()
}

func (c *Client) recordRPCMetric(method string, start time.Time, err error) {
	if c.metrics == nil {
		return
	}
	st := "ok"
	if err != nil {
		st = "error"
	}
	c.metrics.RPCLatencySecs.WithLabelValues(method, st).Observe(time.Since(start).Seconds())
}

func (c *Client) superviseLoop() {
	defer c.wg.Done()

	backoff := c.opts.ReconnectMinBackoff
	for {
		if c.baseCtx.Err() != nil {
			return
		}

		if c.conn != nil {
			c.conn.ResetConnectBackoff()
		}

		forceFull := !c.ready.Load() || c.forceFullResync.Load()
		if !c.ready.Load() {
			c.setState(StateInitSync)
		} else {
			c.setState(StateResyncing)
		}
		err := c.connectAndServe(forceFull)

		if c.baseCtx.Err() != nil {
			return
		}

		if errors.Is(err, errNeedFullResync) {
			c.forceFullResync.Store(true)
			c.setState(StateResyncing)
			backoff = c.opts.ReconnectMinBackoff
			continue
		}

		if err != nil {
			slog.Warn("fuse-client disconnected", "client_id", c.cfg.ClientID, "error", err)
		}
		c.setState(StateDisconnected)

		jitter := time.Duration(rand.Int63n(int64(backoff/4) + 1))
		timer := time.NewTimer(backoff + jitter)
		select {
		case <-c.baseCtx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		backoff *= 2
		if backoff > c.opts.ReconnectMaxBackoff {
			backoff = c.opts.ReconnectMaxBackoff
		}
	}
}

func (c *Client) connectAndServe(forceFull bool) error {
	_, prevInstanceID, prevSeq := c.currentSession()

	var (
		stream   cachev1.CacheService_WatchClient
		wCtx     context.Context
		wCancel  context.CancelFunc
		regResp  *cachev1.RegisteredResponse
		fullSync bool
	)

	if forceFull || prevInstanceID == "" {
		fullSync = true
		if prevInstanceID != "" && c.metrics != nil {
			c.metrics.ResyncsTotal.WithLabelValues("full").Inc()
		}
	} else {
		var err error
		var needFull bool
		stream, wCtx, wCancel, regResp, needFull, err = c.openWatchAndRegister(prevInstanceID, prevSeq)
		if err != nil {
			return err
		}
		if needFull {
			wCancel()
			fullSync = true
			if c.metrics != nil {
				c.metrics.ResyncsTotal.WithLabelValues("full").Inc()
			}
		} else if c.metrics != nil {
			c.metrics.ResyncsTotal.WithLabelValues("incremental").Inc()
		}
	}

	if fullSync {
		snapInstanceID, snapSeq, entries, err := c.fetchSnapshot()
		if err != nil {
			return err
		}

		sameInstance := prevInstanceID != "" && prevInstanceID == snapInstanceID

		if !sameInstance {
			c.lru.ClearAll()
		} else {
			perMount := make(map[string]map[string]EntryValidator, len(c.mountNames))
			for _, m := range c.mountNames {
				perMount[m] = make(map[string]EntryValidator)
			}
			for _, e := range entries {
				if e == nil || e.IsDir {
					continue
				}
				if mv, ok := perMount[e.Mount]; ok {
					mv[e.Path] = EntryValidator{
						Ino:     e.Ino,
						Size:    e.Size,
						MtimeNs: e.MtimeNs,
						Version: e.Version,
					}
				}
			}
			for m, valid := range perMount {
				c.lru.ReconcileMount(m, valid)
			}
		}

		if prevInstanceID != "" && c.invalidator != nil {
			c.invalidator.InvalidateAll(c.baseCtx, c.mountNames)
		}
		c.meta.ReplaceSnapshot(c.mountNames, entries)
		c.sessMu.Lock()
		c.sessionID = ""
		c.serverInstanceID = snapInstanceID
		c.lastSeq = snapSeq
		c.sessMu.Unlock()
		c.forceFullResync.Store(false)

		var needFull bool
		stream, wCtx, wCancel, regResp, needFull, err = c.openWatchAndRegister(snapInstanceID, snapSeq)
		if err != nil {
			return err
		}
		if needFull {
			wCancel()
			return errNeedFullResync
		}
	}

	defer func() {
		wCancel()
		c.sessMu.Lock()
		c.watchCancel = nil
		c.sessMu.Unlock()
	}()

	c.sessMu.Lock()
	c.sessionID = regResp.SessionId
	c.serverInstanceID = regResp.ServerInstanceId
	c.serverVersion = regResp.GetServerVersion()
	c.serverCommit = regResp.GetServerCommit()
	c.watchCancel = wCancel
	c.sessMu.Unlock()

	// Process any replayed events before advancing lastSeq to CurrentSeq or
	// marking CONNECTED.
	for i := uint64(0); i < regResp.ReplayCount; i++ {
		msg, err := c.recvWatchWithTimeout(wCtx, stream, c.cfg.RPCTimeout)
		if err != nil {
			return err
		}
		switch p := msg.Payload.(type) {
		case *cachev1.WatchServerMsg_Event:
			if applyErr := c.applyAndAckEvent(wCtx, stream, regResp.SessionId, p.Event); applyErr != nil {
				return applyErr
			}
		case *cachev1.WatchServerMsg_FullResync:
			return errNeedFullResync
		}
	}

	c.setLastSeq(regResp.CurrentSeq)
	c.ready.Store(true)
	c.readyOnce.Do(func() { close(c.readyCh) })
	c.setState(StateConnected)

	srvVersion := regResp.GetServerVersion()
	if srvVersion == "" {
		srvVersion = "unknown"
	}
	srvCommit := regResp.GetServerCommit()
	if srvCommit == "" {
		srvCommit = "unknown"
	}
	slog.Info("fuse-client connected to cache-server",
		"client_id", c.cfg.ClientID,
		"version", version.Version,
		"commit", version.ShortCommit(),
		"server_version", srvVersion,
		"server_commit", srvCommit,
		"server_instance_id", regResp.ServerInstanceId,
		"session_id", regResp.SessionId,
		"current_seq", regResp.CurrentSeq,
	)

	return c.runWatchAndHeartbeat(wCtx, wCancel, stream, regResp.SessionId)
}

func (c *Client) fetchSnapshot() (string, uint64, []*cachev1.MetaEntry, error) {
	ctx, cancel := context.WithTimeout(c.baseCtx, c.snapshotTimeout())
	defer cancel()

	stream, err := c.rpc.GetSnapshot(ctx, &cachev1.GetSnapshotRequest{Mounts: c.mountNames})
	if err != nil {
		return "", 0, nil, err
	}

	var (
		instanceID string
		seq        uint64
		entries    []*cachev1.MetaEntry
	)
	for {
		chunk, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return "", 0, nil, err
		}
		instanceID = chunk.ServerInstanceId
		seq = chunk.CurrentSeq
		entries = append(entries, chunk.Entries...)
	}
	return instanceID, seq, entries, nil
}

func (c *Client) openWatchAndRegister(prevInstanceID string, lastSeq uint64) (
	cachev1.CacheService_WatchClient,
	context.Context,
	context.CancelFunc,
	*cachev1.RegisteredResponse,
	bool,
	error,
) {
	wCtx, wCancel := context.WithCancel(c.baseCtx)
	stream, err := c.rpc.Watch(wCtx)
	if err != nil {
		wCancel()
		return nil, nil, nil, nil, false, err
	}

	regReq := &cachev1.WatchClientMsg{
		Payload: &cachev1.WatchClientMsg_Register{
			Register: &cachev1.RegisterRequest{
				ClientId:             c.cfg.ClientID,
				Mounts:               c.mountNames,
				PrevServerInstanceId: prevInstanceID,
				LastSeq:              lastSeq,
			},
		},
	}
	if err := c.sendWatchWithTimeout(wCtx, stream, regReq, c.cfg.RPCTimeout); err != nil {
		wCancel()
		return nil, nil, nil, nil, false, err
	}

	first, err := c.recvWatchWithTimeout(wCtx, stream, c.cfg.RPCTimeout)
	if err != nil {
		wCancel()
		return nil, nil, nil, nil, false, err
	}
	if first.GetFullResync() != nil {
		return stream, wCtx, wCancel, nil, true, nil
	}
	regResp := first.GetRegistered()
	if regResp == nil {
		wCancel()
		return nil, nil, nil, nil, false, errors.New("unexpected Watch handshake response")
	}
	return stream, wCtx, wCancel, regResp, false, nil
}

func (c *Client) sendWatchWithTimeout(ctx context.Context, stream cachev1.CacheService_WatchClient, msg *cachev1.WatchClientMsg, timeout time.Duration) error {
	done := make(chan error, 1)
	go func() {
		c.watchSendMu.Lock()
		err := stream.Send(msg)
		c.watchSendMu.Unlock()
		done <- err
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case err := <-done:
		return err
	case <-timer.C:
		return context.DeadlineExceeded
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Client) recvWatchWithTimeout(ctx context.Context, stream cachev1.CacheService_WatchClient, timeout time.Duration) (*cachev1.WatchServerMsg, error) {
	type res struct {
		msg *cachev1.WatchServerMsg
		err error
	}
	done := make(chan res, 1)
	go func() {
		msg, err := stream.Recv()
		done <- res{msg: msg, err: err}
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case r := <-done:
		return r.msg, r.err
	case <-timer.C:
		return nil, context.DeadlineExceeded
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *Client) runWatchAndHeartbeat(
	wCtx context.Context,
	wCancel context.CancelFunc,
	stream cachev1.CacheService_WatchClient,
	sessionID string,
) error {
	var lastActivity atomic.Int64
	lastActivity.Store(time.Now().UnixNano())

	hbErrCh := make(chan error, 1)
	var hbWg sync.WaitGroup
	hbWg.Add(1)
	go func() {
		defer hbWg.Done()
		ticker := time.NewTicker(c.cfg.HeartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-wCtx.Done():
				return
			case <-ticker.C:
				last := time.Unix(0, lastActivity.Load())
				if time.Since(last) > c.cfg.HeartbeatInterval+c.cfg.RPCTimeout {
					hbErrCh <- context.DeadlineExceeded
					wCancel()
					return
				}
				err := c.sendWatchWithTimeout(wCtx, stream, &cachev1.WatchClientMsg{
					Payload: &cachev1.WatchClientMsg_Heartbeat{
						Heartbeat: &cachev1.HeartbeatRequest{
							SessionId:   sessionID,
							TimestampNs: time.Now().UnixNano(),
						},
					},
				}, c.cfg.RPCTimeout)
				if err != nil {
					hbErrCh <- err
					wCancel()
					return
				}
			}
		}
	}()
	defer func() {
		wCancel()
		hbWg.Wait()
	}()

	for {
		msg, err := stream.Recv()
		if err != nil {
			select {
			case hbErr := <-hbErrCh:
				return hbErr
			default:
				return err
			}
		}
		lastActivity.Store(time.Now().UnixNano())

		switch p := msg.Payload.(type) {
		case *cachev1.WatchServerMsg_Event:
			if applyErr := c.applyAndAckEvent(wCtx, stream, sessionID, p.Event); applyErr != nil {
				return applyErr
			}
			lastActivity.Store(time.Now().UnixNano())
		case *cachev1.WatchServerMsg_FullResync:
			return errNeedFullResync
		case *cachev1.WatchServerMsg_HeartbeatAck:
			c.setLastSeq(p.HeartbeatAck.GetCurrentSeq())
		}
	}
}

func (c *Client) applyAndAckEvent(
	ctx context.Context,
	stream cachev1.CacheService_WatchClient,
	sessionID string,
	ev *cachev1.InvalidationEvent,
) error {
	if ev == nil {
		return nil
	}
	start := time.Now()
	isSelfOrigin := sessionID != "" && ev.OriginSessionId == sessionID

	if isSelfOrigin {
		switch ev.Kind {
		case cachev1.InvalidationKind_INVALIDATION_KIND_PUT,
			cachev1.InvalidationKind_INVALIDATION_KIND_CREATE:
			if ev.Entry != nil {
				c.lru.DeleteOlderThan(ev.Mount, ev.Path, ev.Entry.Version)
			}
		case cachev1.InvalidationKind_INVALIDATION_KIND_UNLINK,
			cachev1.InvalidationKind_INVALIDATION_KIND_RMDIR:
			c.lru.Delete(ev.Mount, ev.Path)
		case cachev1.InvalidationKind_INVALIDATION_KIND_TRUNCATE:
			if ev.Entry != nil {
				c.lru.DeleteOlderThan(ev.Mount, ev.Path, ev.Entry.Version)
			}
		case cachev1.InvalidationKind_INVALIDATION_KIND_SETATTR:
			if ev.Entry != nil {
				c.lru.UpdateMetaIfMatch(ev.Mount, ev.Path, ev.Entry.Ino, ev.Entry.Size, ev.Entry.Version, ev.Entry.MtimeNs)
			}
		case cachev1.InvalidationKind_INVALIDATION_KIND_SYMLINK:
			c.lru.Delete(ev.Mount, ev.Path)
		case cachev1.InvalidationKind_INVALIDATION_KIND_RENAME_FILE:
			c.lru.Delete(ev.Mount, ev.Path)
			c.lru.Delete(ev.Mount, ev.NewPath)
		case cachev1.InvalidationKind_INVALIDATION_KIND_RENAME_DIR:
			c.lru.EvictPrefix(ev.Mount, ev.Path)
			c.lru.EvictPrefix(ev.Mount, ev.NewPath)
		}

		_, repaired := c.meta.ApplyEvent(ev)
		if len(repaired) > 0 {
			c.scheduleIncrementalReconcile()
		}
		c.setLastSeq(ev.Seq)
		return nil
	}

	switch ev.Kind {
	case cachev1.InvalidationKind_INVALIDATION_KIND_PUT,
		cachev1.InvalidationKind_INVALIDATION_KIND_CREATE,
		cachev1.InvalidationKind_INVALIDATION_KIND_TRUNCATE,
		cachev1.InvalidationKind_INVALIDATION_KIND_UNLINK,
		cachev1.InvalidationKind_INVALIDATION_KIND_RMDIR,
		cachev1.InvalidationKind_INVALIDATION_KIND_SYMLINK:
		c.lru.Delete(ev.Mount, ev.Path)
	case cachev1.InvalidationKind_INVALIDATION_KIND_SETATTR:
		if ev.Entry != nil {
			c.lru.UpdateMetaIfMatch(ev.Mount, ev.Path, ev.Entry.Ino, ev.Entry.Size, ev.Entry.Version, ev.Entry.MtimeNs)
		} else {
			c.lru.Delete(ev.Mount, ev.Path)
		}
	case cachev1.InvalidationKind_INVALIDATION_KIND_RENAME_FILE:
		c.lru.Delete(ev.Mount, ev.Path)
		c.lru.Delete(ev.Mount, ev.NewPath)
	case cachev1.InvalidationKind_INVALIDATION_KIND_RENAME_DIR:
		c.lru.EvictPrefix(ev.Mount, ev.Path)
		c.lru.EvictPrefix(ev.Mount, ev.NewPath)
	}

	affected, repaired := c.meta.ApplyEvent(ev)
	if len(repaired) > 0 {
		slog.Debug("fuse-client synthesized missing ancestor; scheduling background reconcile",
			"client_id", c.cfg.ClientID,
			"mount", ev.Mount,
			"path", ev.Path,
			"seq", ev.Seq,
			"repaired", repaired,
		)
		c.scheduleIncrementalReconcile()
	}

	if c.invalidator != nil && len(affected) > 0 {
		c.invalidator.Invalidate(ctx, InvalidationNotice{
			Event:         ev,
			AffectedPaths: affected,
		})
	}

	if c.metrics != nil {
		c.metrics.InvalidationAckDelaySecs.Observe(time.Since(start).Seconds())
	}

	c.setLastSeq(ev.Seq)
	c.watchSendMu.Lock()
	err := stream.Send(&cachev1.WatchClientMsg{
		Payload: &cachev1.WatchClientMsg_Ack{
			Ack: &cachev1.InvalidationAck{
				SessionId: sessionID,
				Seq:       ev.Seq,
			},
		},
	})
	c.watchSendMu.Unlock()
	return err
}

// AcquireDirtyBytes reserves n bytes from the client-wide dirty buffer budget.
func (c *Client) AcquireDirtyBytes(n int64) error {
	if n < 0 {
		return nil
	}
	if n > int64(c.cfg.MaxFileSize) {
		return ErrFileTooLarge
	}
	for {
		cur := c.dirtyBytes.Load()
		if cur+n > int64(c.cfg.MaxDirtyBytes) {
			return ErrDirtyBudgetExceeded
		}
		if c.dirtyBytes.CompareAndSwap(cur, cur+n) {
			if c.metrics != nil {
				c.metrics.DirtyBytes.Set(float64(cur + n))
			}
			return nil
		}
	}
}

// ReleaseDirtyBytes returns n bytes to the client-wide dirty buffer budget.
func (c *Client) ReleaseDirtyBytes(n int64) {
	if n <= 0 {
		return
	}
	after := c.dirtyBytes.Add(-n)
	if after < 0 {
		c.dirtyBytes.Store(0)
		after = 0
	}
	if c.metrics != nil {
		c.metrics.DirtyBytes.Set(float64(after))
	}
}

// Lookup returns metadata for relPath from the local pinned MetaMirror.
func (c *Client) Lookup(mount, relPath string) (*cachev1.MetaEntry, error) {
	if !c.Ready() {
		return nil, ErrDisconnected
	}
	norm := normalizeClientPath(relPath)
	entry, ok := c.meta.Get(mount, norm)
	if !ok {
		return nil, syscall.ENOENT
	}
	return entry, nil
}

// Readdir lists direct children of dirRelPath from the local pinned MetaMirror.
func (c *Client) Readdir(mount, dirRelPath string) ([]*cachev1.MetaEntry, error) {
	if !c.Ready() {
		return nil, ErrDisconnected
	}
	norm := normalizeClientPath(dirRelPath)
	entries, ok := c.meta.ListChildren(mount, norm)
	if !ok {
		return nil, syscall.ENOENT
	}
	return entries, nil
}

// ReadFile returns the file contents and metadata, serving from RAM even when
// disconnected (stale-while-disconnected) and failing fast on cache misses.
func (c *Client) ReadFile(ctx context.Context, mount, relPath string) ([]byte, *cachev1.MetaEntry, error) {
	if !c.Ready() {
		return nil, nil, ErrDisconnected
	}
	norm := normalizeClientPath(relPath)

	metaEntry, ok := c.meta.Get(mount, norm)
	if ok {
		if metaEntry.IsDir {
			return nil, nil, syscall.EISDIR
		}
		if data, hit := c.lru.Get(mount, norm, metaEntry.Version); hit {
			if c.metrics != nil {
				c.metrics.CacheHitsTotal.Inc()
			}
			return data, metaEntry, nil
		}
	}

	if c.State() != StateConnected {
		return nil, nil, ErrDisconnected
	}
	if !ok {
		return nil, nil, syscall.ENOENT
	}

	if c.metrics != nil {
		c.metrics.CacheMissesTotal.Inc()
	}

	res, err := c.lru.DoSingleflight(ctx, mount, norm, func() (LoadResult, error) {
		if curMeta, exists := c.meta.Get(mount, norm); exists {
			if data, hit := c.lru.Get(mount, norm, curMeta.Version); hit {
				return LoadResult{Data: data, Entry: curMeta}, nil
			}
		}

		start := time.Now()
		rpcCtx, cancel := c.rpcContext(ctx)
		defer cancel()

		stream, err := c.rpc.GetFile(rpcCtx, &cachev1.GetFileRequest{Mount: mount, Path: norm})
		if err != nil {
			c.recordRPCMetric("GetFile", start, err)
			if isTransportError(ctx, err) {
				c.markDisconnected()
			}
			return LoadResult{}, ToErrno(err)
		}

		var fetchedEntry *cachev1.MetaEntry
		var buf bytes.Buffer
		for {
			chunk, recvErr := stream.Recv()
			if errors.Is(recvErr, io.EOF) {
				break
			}
			if recvErr != nil {
				c.recordRPCMetric("GetFile", start, recvErr)
				if isTransportError(ctx, recvErr) {
					c.markDisconnected()
				}
				return LoadResult{}, ToErrno(recvErr)
			}
			if chunk.Entry != nil && fetchedEntry == nil {
				fetchedEntry = chunk.Entry
				if fetchedEntry.Size > 0 && fetchedEntry.Size <= uint64(c.cfg.MaxFileSize) {
					buf.Grow(int(fetchedEntry.Size))
				}
			}
			if len(chunk.Data) > 0 {
				buf.Write(chunk.Data)
			}
		}
		c.recordRPCMetric("GetFile", start, nil)
		if fetchedEntry == nil {
			return LoadResult{}, syscall.EIO
		}

		data := buf.Bytes()
		if curMeta, stillThere := c.meta.Get(mount, norm); stillThere && curMeta.Version == fetchedEntry.Version && curMeta.Ino == fetchedEntry.Ino {
			c.lru.Put(mount, norm, fetchedEntry.Ino, fetchedEntry.Version, fetchedEntry.MtimeNs, data)
		}
		return LoadResult{Data: data, Entry: fetchedEntry}, nil
	})
	if err != nil {
		return nil, nil, err
	}
	return res.Data, res.Entry, nil
}

// PutFile atomically writes data to the server and waits for the synchronous
// invalidation barrier. Files exceeding MaxFileSize fail immediately with EFBIG.
func (c *Client) PutFile(
	ctx context.Context,
	mount, relPath string,
	data []byte,
	mode uint32,
	setMtime bool,
	mtimeNs int64,
	exclusive bool,
) (*cachev1.MetaEntry, error) {
	if int64(len(data)) > int64(c.cfg.MaxFileSize) {
		return nil, ErrFileTooLarge
	}
	if c.State() != StateConnected {
		return nil, ErrDisconnected
	}

	norm := normalizeClientPath(relPath)
	sessionID, _, _ := c.currentSession()
	start := time.Now()

	rpcCtx, cancel := c.rpcContext(ctx)
	defer cancel()

	stream, err := c.rpc.PutFile(rpcCtx)
	if err != nil {
		c.recordRPCMetric("PutFile", start, err)
		if isTransportError(ctx, err) {
			c.markDisconnected()
		}
		return nil, ToErrno(err)
	}

	if err := stream.Send(&cachev1.PutFileChunk{
		Payload: &cachev1.PutFileChunk_Header{
			Header: &cachev1.PutFileHeader{
				SessionId:    sessionID,
				Mount:        mount,
				Path:         norm,
				Mode:         mode,
				MtimeNs:      mtimeNs,
				SetMtime:     setMtime,
				Exclusive:    exclusive,
				ExpectedSize: uint64(len(data)),
			},
		},
	}); err != nil {
		c.recordRPCMetric("PutFile", start, err)
		if isTransportError(ctx, err) {
			c.markDisconnected()
		}
		return nil, ToErrno(err)
	}

	for off := 0; off < len(data); off += clientPutChunkSize {
		end := off + clientPutChunkSize
		if end > len(data) {
			end = len(data)
		}
		if err := stream.Send(&cachev1.PutFileChunk{
			Payload: &cachev1.PutFileChunk_Data{Data: data[off:end]},
		}); err != nil {
			c.recordRPCMetric("PutFile", start, err)
			if isTransportError(ctx, err) {
				c.markDisconnected()
			}
			return nil, ToErrno(err)
		}
	}

	resp, err := stream.CloseAndRecv()
	c.recordRPCMetric("PutFile", start, err)
	if err != nil {
		if isTransportError(ctx, err) {
			c.markDisconnected()
		}
		return nil, ToErrno(err)
	}

	applied, repaired := c.meta.UpsertAtSeq(resp.Entry, resp.Seq)
	if applied {
		c.lru.Put(mount, norm, resp.Entry.Ino, resp.Entry.Version, resp.Entry.MtimeNs, data)
	}
	if len(repaired) > 0 {
		c.scheduleIncrementalReconcile()
	}
	c.setLastSeq(resp.Seq)
	return resp.Entry, nil
}

func (c *Client) CreateFile(ctx context.Context, mount, relPath string, mode uint32, exclusive bool) (*cachev1.MetaEntry, error) {
	if c.State() != StateConnected {
		return nil, ErrDisconnected
	}
	norm := normalizeClientPath(relPath)
	sessionID, _, _ := c.currentSession()
	start := time.Now()

	rpcCtx, cancel := c.rpcContext(ctx)
	defer cancel()

	resp, err := c.rpc.CreateFile(rpcCtx, &cachev1.CreateFileRequest{
		SessionId: sessionID,
		Mount:     mount,
		Path:      norm,
		Mode:      mode,
		Exclusive: exclusive,
	})
	c.recordRPCMetric("CreateFile", start, err)
	if err != nil {
		if isTransportError(ctx, err) {
			c.markDisconnected()
		}
		return nil, ToErrno(err)
	}
	applied, repaired := c.meta.UpsertAtSeq(resp.Entry, resp.Seq)
	if applied {
		c.lru.Put(mount, norm, resp.Entry.Ino, resp.Entry.Version, resp.Entry.MtimeNs, nil)
	}
	if len(repaired) > 0 {
		c.scheduleIncrementalReconcile()
	}
	c.setLastSeq(resp.Seq)
	return resp.Entry, nil
}

func (c *Client) Unlink(ctx context.Context, mount, relPath string) error {
	if c.State() != StateConnected {
		return ErrDisconnected
	}
	norm := normalizeClientPath(relPath)
	sessionID, _, _ := c.currentSession()
	start := time.Now()

	rpcCtx, cancel := c.rpcContext(ctx)
	defer cancel()

	resp, err := c.rpc.Unlink(rpcCtx, &cachev1.UnlinkRequest{
		SessionId: sessionID,
		Mount:     mount,
		Path:      norm,
	})
	c.recordRPCMetric("Unlink", start, err)
	if err != nil {
		if isTransportError(ctx, err) {
			c.markDisconnected()
		}
		return ToErrno(err)
	}
	c.lru.Delete(mount, norm)
	c.meta.RemoveAtSeq(mount, norm, resp.Seq)
	c.setLastSeq(resp.Seq)
	return nil
}

func (c *Client) Mkdir(ctx context.Context, mount, relPath string, mode uint32) (*cachev1.MetaEntry, error) {
	if c.State() != StateConnected {
		return nil, ErrDisconnected
	}
	norm := normalizeClientPath(relPath)
	sessionID, _, _ := c.currentSession()
	start := time.Now()

	rpcCtx, cancel := c.rpcContext(ctx)
	defer cancel()

	resp, err := c.rpc.Mkdir(rpcCtx, &cachev1.MkdirRequest{
		SessionId: sessionID,
		Mount:     mount,
		Path:      norm,
		Mode:      mode,
	})
	c.recordRPCMetric("Mkdir", start, err)
	if err != nil {
		if isTransportError(ctx, err) {
			c.markDisconnected()
		}
		if status.Code(err) == codes.AlreadyExists {
			if _, ok := c.meta.Get(mount, norm); !ok {
				deadline := time.Now().Add(50 * time.Millisecond)
				for time.Now().Before(deadline) {
					if _, ok := c.meta.Get(mount, norm); ok {
						break
					}
					time.Sleep(time.Millisecond)
				}
			}
		}
		return nil, ToErrno(err)
	}
	_, repaired := c.meta.UpsertAtSeq(resp.Entry, resp.Seq)
	if len(repaired) > 0 {
		c.scheduleIncrementalReconcile()
	}
	c.setLastSeq(resp.Seq)
	return resp.Entry, nil
}

func (c *Client) Rmdir(ctx context.Context, mount, relPath string) error {
	if c.State() != StateConnected {
		return ErrDisconnected
	}
	norm := normalizeClientPath(relPath)
	sessionID, _, _ := c.currentSession()
	start := time.Now()

	rpcCtx, cancel := c.rpcContext(ctx)
	defer cancel()

	resp, err := c.rpc.Rmdir(rpcCtx, &cachev1.RmdirRequest{
		SessionId: sessionID,
		Mount:     mount,
		Path:      norm,
	})
	c.recordRPCMetric("Rmdir", start, err)
	if err != nil {
		if isTransportError(ctx, err) {
			c.markDisconnected()
		}
		return ToErrno(err)
	}
	c.lru.Delete(mount, norm)
	c.meta.RemoveAtSeq(mount, norm, resp.Seq)
	c.setLastSeq(resp.Seq)
	return nil
}

func (c *Client) Rename(ctx context.Context, mount, oldRel, newRel string) (*cachev1.MetaEntry, error) {
	if c.State() != StateConnected {
		return nil, ErrDisconnected
	}
	oldNorm := normalizeClientPath(oldRel)
	newNorm := normalizeClientPath(newRel)
	sessionID, _, _ := c.currentSession()
	start := time.Now()

	rpcCtx, cancel := c.rpcContext(ctx)
	defer cancel()

	resp, err := c.rpc.Rename(rpcCtx, &cachev1.RenameRequest{
		SessionId: sessionID,
		Mount:     mount,
		OldPath:   oldNorm,
		NewPath:   newNorm,
	})
	c.recordRPCMetric("Rename", start, err)
	if err != nil {
		if isTransportError(ctx, err) {
			c.markDisconnected()
		}
		return nil, ToErrno(err)
	}
	c.lru.EvictPrefix(mount, oldNorm)
	c.lru.EvictPrefix(mount, newNorm)
	_, repaired := c.meta.RenameAtSeq(mount, oldNorm, newNorm, resp.Entry, resp.Seq)
	if len(repaired) > 0 {
		c.scheduleIncrementalReconcile()
	}
	c.setLastSeq(resp.Seq)
	return resp.Entry, nil
}

func (c *Client) Truncate(ctx context.Context, mount, relPath string, size uint64) (*cachev1.MetaEntry, error) {
	if size > uint64(c.cfg.MaxFileSize) {
		return nil, ErrFileTooLarge
	}
	if c.State() != StateConnected {
		return nil, ErrDisconnected
	}
	norm := normalizeClientPath(relPath)
	sessionID, _, _ := c.currentSession()
	start := time.Now()

	rpcCtx, cancel := c.rpcContext(ctx)
	defer cancel()

	resp, err := c.rpc.Truncate(rpcCtx, &cachev1.TruncateRequest{
		SessionId: sessionID,
		Mount:     mount,
		Path:      norm,
		Size:      size,
	})
	c.recordRPCMetric("Truncate", start, err)
	if err != nil {
		if isTransportError(ctx, err) {
			c.markDisconnected()
		}
		return nil, ToErrno(err)
	}
	c.lru.Delete(mount, norm)
	_, repaired := c.meta.UpsertAtSeq(resp.Entry, resp.Seq)
	if len(repaired) > 0 {
		c.scheduleIncrementalReconcile()
	}
	c.setLastSeq(resp.Seq)
	return resp.Entry, nil
}

func (c *Client) SetAttr(ctx context.Context, mount, relPath string, setMode bool, mode uint32, setMtime bool, mtimeNs int64) (*cachev1.MetaEntry, error) {
	if c.State() != StateConnected {
		return nil, ErrDisconnected
	}
	norm := normalizeClientPath(relPath)
	sessionID, _, _ := c.currentSession()
	start := time.Now()

	rpcCtx, cancel := c.rpcContext(ctx)
	defer cancel()

	resp, err := c.rpc.SetAttr(rpcCtx, &cachev1.SetAttrRequest{
		SessionId: sessionID,
		Mount:     mount,
		Path:      norm,
		SetMode:   setMode,
		Mode:      mode,
		SetMtime:  setMtime,
		MtimeNs:   mtimeNs,
	})
	c.recordRPCMetric("SetAttr", start, err)
	if err != nil {
		if isTransportError(ctx, err) {
			c.markDisconnected()
		}
		return nil, ToErrno(err)
	}
	c.lru.UpdateMetaIfMatch(mount, norm, resp.Entry.Ino, resp.Entry.Size, resp.Entry.Version, resp.Entry.MtimeNs)
	_, repaired := c.meta.UpsertAtSeq(resp.Entry, resp.Seq)
	if len(repaired) > 0 {
		c.scheduleIncrementalReconcile()
	}
	c.setLastSeq(resp.Seq)
	return resp.Entry, nil
}

func (c *Client) Symlink(ctx context.Context, mount, relPath, target string) (*cachev1.MetaEntry, error) {
	if c.State() != StateConnected {
		return nil, ErrDisconnected
	}
	norm := normalizeClientPath(relPath)
	sessionID, _, _ := c.currentSession()
	start := time.Now()

	rpcCtx, cancel := c.rpcContext(ctx)
	defer cancel()

	resp, err := c.rpc.Symlink(rpcCtx, &cachev1.SymlinkRequest{
		SessionId: sessionID,
		Mount:     mount,
		Path:      norm,
		Target:    target,
	})
	c.recordRPCMetric("Symlink", start, err)
	if err != nil {
		if isTransportError(ctx, err) {
			c.markDisconnected()
		}
		return nil, ToErrno(err)
	}
	c.lru.Delete(mount, norm)
	_, repaired := c.meta.UpsertAtSeq(resp.Entry, resp.Seq)
	if len(repaired) > 0 {
		c.scheduleIncrementalReconcile()
	}
	c.setLastSeq(resp.Seq)
	return resp.Entry, nil
}
