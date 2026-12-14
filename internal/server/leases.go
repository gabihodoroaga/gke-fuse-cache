package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"sync"
	"time"

	cachev1 "github.com/gabihodoroaga/gke-fuse-cache/api/proto/v1"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/config"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/metrics"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/version"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newRandomHexID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// eventRing is a bounded circular buffer storing the most recent N InvalidationEvents
// in strict monotonic seq order.
type eventRing struct {
	buf    []*cachev1.InvalidationEvent
	cap    int
	minSeq uint64
	maxSeq uint64
	count  int
}

func newEventRing(capacity int) *eventRing {
	if capacity <= 0 {
		capacity = 10000
	}
	return &eventRing{
		buf: make([]*cachev1.InvalidationEvent, capacity),
		cap: capacity,
	}
}

func (r *eventRing) Append(ev *cachev1.InvalidationEvent) {
	slot := int((ev.Seq - 1) % uint64(r.cap))
	r.buf[slot] = ev
	r.maxSeq = ev.Seq
	if r.count < r.cap {
		r.count++
		if r.count == 1 {
			r.minSeq = ev.Seq
		}
	} else {
		r.minSeq = r.maxSeq - uint64(r.cap) + 1
	}
}

// SliceSince returns all events with seq in (afterSeq, maxSeq] in ascending order.
// Returns (nil, false) if any required event has already been overwritten.
func (r *eventRing) SliceSince(afterSeq uint64) ([]*cachev1.InvalidationEvent, bool) {
	if r.count == 0 || afterSeq+1 < r.minSeq {
		return nil, false
	}
	if afterSeq >= r.maxSeq {
		return nil, true
	}
	n := int(r.maxSeq - afterSeq)
	out := make([]*cachev1.InvalidationEvent, 0, n)
	for seq := afterSeq + 1; seq <= r.maxSeq; seq++ {
		slot := int((seq - 1) % uint64(r.cap))
		ev := r.buf[slot]
		if ev == nil || ev.Seq != seq {
			return nil, false
		}
		out = append(out, ev)
	}
	return out, true
}

// clientSession represents one active FUSE client Watch stream.
type clientSession struct {
	id        string
	clientID  string
	mounts    map[string]struct{} // empty means subscribed to all mounts
	sendCh    chan *cachev1.WatchServerMsg
	doneCh    chan struct{}
	closeOnce sync.Once

	mu              sync.Mutex
	lastAckedSeq    uint64
	lastSentPeerSeq uint64
	lastHeartbeat   time.Time
	ackNotifyCh     chan struct{}
}

func newClientSession(id, clientID string, mounts []string, initialSeq uint64, sendBufCap int) *clientSession {
	mset := make(map[string]struct{}, len(mounts))
	for _, m := range mounts {
		mset[m] = struct{}{}
	}
	return &clientSession{
		id:            id,
		clientID:      clientID,
		mounts:        mset,
		sendCh:        make(chan *cachev1.WatchServerMsg, sendBufCap),
		doneCh:        make(chan struct{}),
		lastAckedSeq:  initialSeq,
		lastHeartbeat: time.Now(),
		ackNotifyCh:   make(chan struct{}),
	}
}

func (s *clientSession) close() {
	s.closeOnce.Do(func() {
		close(s.doneCh)
	})
}

func (s *clientSession) wantsMount(mount string) bool {
	if len(s.mounts) == 0 {
		return true
	}
	_, ok := s.mounts[mount]
	return ok
}

func (s *clientSession) touchHeartbeat() {
	s.mu.Lock()
	s.lastHeartbeat = time.Now()
	s.mu.Unlock()
}

func (s *clientSession) recordSentPeerSeq(seq uint64) {
	s.mu.Lock()
	if seq > s.lastSentPeerSeq {
		s.lastSentPeerSeq = seq
	}
	s.mu.Unlock()
}

func (s *clientSession) targetPeerSeq() uint64 {
	s.mu.Lock()
	t := s.lastSentPeerSeq
	s.mu.Unlock()
	return t
}

func (s *clientSession) recordAck(seq uint64) {
	s.mu.Lock()
	s.lastHeartbeat = time.Now()
	if seq > s.lastAckedSeq {
		s.lastAckedSeq = seq
		close(s.ackNotifyCh)
		s.ackNotifyCh = make(chan struct{})
	}
	s.mu.Unlock()
}

func (s *clientSession) heartbeatAge(now time.Time) time.Duration {
	s.mu.Lock()
	age := now.Sub(s.lastHeartbeat)
	s.mu.Unlock()
	return age
}

// waitAck blocks until lastAckedSeq >= targetSeq, the session closes, or deadlineCh closes.
// Returns true if ACKed or session closed, false if deadlineCh fired first.
func (s *clientSession) waitAck(targetSeq uint64, deadlineCh <-chan struct{}) bool {
	for {
		s.mu.Lock()
		if s.lastAckedSeq >= targetSeq {
			s.mu.Unlock()
			return true
		}
		notify := s.ackNotifyCh
		s.mu.Unlock()

		select {
		case <-notify:
		case <-s.doneCh:
			return true
		case <-deadlineCh:
			return false
		}
	}
}

// LeaseManager manages client Watch sessions, heartbeats, the event ring buffer,
// and strict synchronous invalidation barriers with unresponsive peer eviction.
type LeaseManager struct {
	cfg              *config.ServerConfig
	metrics          *metrics.ServerMetrics
	serverInstanceID string

	mu             sync.Mutex
	latestSeq      uint64
	ring           *eventRing
	sessions       map[string]*clientSession
	pendingTargets map[uint64][]*clientSession
	closed         bool

	stopCh chan struct{}
	wg     sync.WaitGroup
}

// NewLeaseManager constructs a LeaseManager initialized at initialSeq.
func NewLeaseManager(cfg *config.ServerConfig, initialSeq uint64, m *metrics.ServerMetrics) *LeaseManager {
	return &LeaseManager{
		cfg:              cfg,
		metrics:          m,
		serverInstanceID: newRandomHexID(),
		latestSeq:        initialSeq,
		ring:             newEventRing(cfg.RingBufferSize),
		sessions:         make(map[string]*clientSession),
		pendingTargets:   make(map[uint64][]*clientSession),
		stopCh:           make(chan struct{}),
	}
}

// ServerInstanceID returns the unique UUID generated for this server process boot.
func (lm *LeaseManager) ServerInstanceID() string {
	return lm.serverInstanceID
}

// CurrentSeq returns the latest sequence number observed by the LeaseManager.
func (lm *LeaseManager) CurrentSeq() uint64 {
	lm.mu.Lock()
	seq := lm.latestSeq
	lm.mu.Unlock()
	return seq
}

// Start launches the background heartbeat reaper goroutine.
func (lm *LeaseManager) Start(ctx context.Context) {
	interval := lm.cfg.LeaseTTL / 4
	if interval > 250*time.Millisecond {
		interval = 250 * time.Millisecond
	}
	if interval < 25*time.Millisecond {
		interval = 25 * time.Millisecond
	}

	lm.wg.Add(1)
	go func() {
		defer lm.wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-lm.stopCh:
				return
			case now := <-ticker.C:
				lm.reapExpired(now)
			}
		}
	}()
}

// Close stops the reaper and closes all active Watch sessions.
func (lm *LeaseManager) Close() {
	lm.mu.Lock()
	if !lm.closed {
		lm.closed = true
		close(lm.stopCh)
		for id, sess := range lm.sessions {
			delete(lm.sessions, id)
			sess.close()
		}
		if lm.metrics != nil {
			lm.metrics.ActiveSessions.Set(0)
		}
	}
	lm.mu.Unlock()
	lm.wg.Wait()
}

func (lm *LeaseManager) reapExpired(now time.Time) {
	lm.mu.Lock()
	var expired []*clientSession
	for _, sess := range lm.sessions {
		if sess.heartbeatAge(now) > lm.cfg.LeaseTTL {
			expired = append(expired, sess)
		}
	}
	for _, sess := range expired {
		lm.evictLocked(sess, "heartbeat_timeout")
	}
	lm.mu.Unlock()
}

func (lm *LeaseManager) evictLocked(sess *clientSession, reason string) {
	if _, ok := lm.sessions[sess.id]; !ok {
		return
	}
	delete(lm.sessions, sess.id)
	sess.close()
	if lm.metrics != nil {
		lm.metrics.ActiveSessions.Set(float64(len(lm.sessions)))
		lm.metrics.LeaseEvictionsTotal.WithLabelValues(reason).Inc()
	}
}

// EvictSession forcefully removes a session and closes its Watch stream.
func (lm *LeaseManager) EvictSession(sessionID, reason string) {
	lm.mu.Lock()
	if sess, ok := lm.sessions[sessionID]; ok {
		lm.evictLocked(sess, reason)
	}
	lm.mu.Unlock()
}

// UnregisterSession removes a session when its Watch stream exits normally.
func (lm *LeaseManager) UnregisterSession(sessionID string) {
	lm.mu.Lock()
	if sess, ok := lm.sessions[sessionID]; ok {
		delete(lm.sessions, sessionID)
		sess.close()
		if lm.metrics != nil {
			lm.metrics.ActiveSessions.Set(float64(len(lm.sessions)))
		}
	}
	lm.mu.Unlock()
}

// RecordEvent appends ev to the ring buffer and enqueues it onto all subscribed
// peer sessions. It is intended to be called synchronously from MetaIndex.onEvent.
func (lm *LeaseManager) RecordEvent(ev *cachev1.InvalidationEvent) {
	if ev == nil {
		return
	}
	lm.mu.Lock()
	defer lm.mu.Unlock()

	lm.latestSeq = ev.Seq
	lm.ring.Append(ev)

	// Safety belt: prune any stale unconsumed barrier entries.
	if ev.Seq > 1024 {
		cutoff := ev.Seq - 1024
		for seq := range lm.pendingTargets {
			if seq < cutoff {
				delete(lm.pendingTargets, seq)
			}
		}
	}

	var targets []*clientSession
	msg := &cachev1.WatchServerMsg{
		Payload: &cachev1.WatchServerMsg_Event{Event: ev},
	}

	var overflowed []*clientSession
	for _, sess := range lm.sessions {
		if sess.id == ev.OriginSessionId || !sess.wantsMount(ev.Mount) {
			continue
		}
		select {
		case sess.sendCh <- msg:
			sess.recordSentPeerSeq(ev.Seq)
			targets = append(targets, sess)
		default:
			overflowed = append(overflowed, sess)
		}
	}
	for _, sess := range overflowed {
		lm.evictLocked(sess, "send_buffer_overflow")
	}
	if len(targets) > 0 {
		lm.pendingTargets[ev.Seq] = targets
	}
}

// WaitForBarrier blocks until every peer session that received ev acknowledges it
// or invalidation_ack_timeout expires, evicting any unresponsive peers.
func (lm *LeaseManager) WaitForBarrier(_ context.Context, _ string, ev *cachev1.InvalidationEvent) {
	if ev == nil {
		return
	}

	lm.mu.Lock()
	targets := lm.pendingTargets[ev.Seq]
	delete(lm.pendingTargets, ev.Seq)
	lm.mu.Unlock()

	start := time.Now()
	if len(targets) == 0 {
		if lm.metrics != nil {
			lm.metrics.InvalidationBarrierSecs.Observe(0)
		}
		return
	}

	deadlineCtx, cancel := context.WithTimeout(context.Background(), lm.cfg.InvalidationAckTimeout)
	defer cancel()

	var wg sync.WaitGroup
	for _, sess := range targets {
		wg.Add(1)
		go func(s *clientSession) {
			defer wg.Done()
			if !s.waitAck(ev.Seq, deadlineCtx.Done()) {
				lm.EvictSession(s.id, "ack_timeout")
			}
		}(sess)
	}
	wg.Wait()

	if lm.metrics != nil {
		lm.metrics.InvalidationBarrierSecs.Observe(time.Since(start).Seconds())
	}
}

// WaitForSessionCatchUp waits briefly for sess to ACK any peer invalidation
// events already enqueued on its Watch stream before returning a mutation error
// (e.g. EEXIST or ENOENT) so the caller's MetaMirror reflects the peer's state.
func (lm *LeaseManager) WaitForSessionCatchUp(ctx context.Context, sessionID string) {
	if sessionID == "" {
		return
	}
	lm.mu.Lock()
	sess, ok := lm.sessions[sessionID]
	lm.mu.Unlock()
	if !ok {
		return
	}
	targetSeq := sess.targetPeerSeq()
	if targetSeq == 0 {
		return
	}
	timeout := lm.cfg.InvalidationAckTimeout / 4
	if timeout <= 0 || timeout > 50*time.Millisecond {
		timeout = 50 * time.Millisecond
	}
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	_ = sess.waitAck(targetSeq, waitCtx.Done())
}

// Register validates a client Watch registration, handles incremental replay or
// returns FullResyncRequired, and registers the live session.
func (lm *LeaseManager) Register(req *cachev1.RegisterRequest) (*clientSession, *cachev1.RegisteredResponse, *cachev1.FullResyncRequired) {
	lm.mu.Lock()
	defer lm.mu.Unlock()

	curSeq := lm.latestSeq
	var replayEvents []*cachev1.InvalidationEvent
	initialAckSeq := curSeq

	if req.PrevServerInstanceId != "" || req.LastSeq > 0 {
		if req.PrevServerInstanceId != lm.serverInstanceID {
			return nil, nil, &cachev1.FullResyncRequired{
				ServerInstanceId: lm.serverInstanceID,
				CurrentSeq:       curSeq,
				Reason:           "server_instance_mismatch",
			}
		}
		if req.LastSeq > curSeq {
			return nil, nil, &cachev1.FullResyncRequired{
				ServerInstanceId: lm.serverInstanceID,
				CurrentSeq:       curSeq,
				Reason:           "last_seq_ahead_of_server",
			}
		}
		if req.LastSeq < curSeq {
			events, ok := lm.ring.SliceSince(req.LastSeq)
			if !ok {
				return nil, nil, &cachev1.FullResyncRequired{
					ServerInstanceId: lm.serverInstanceID,
					CurrentSeq:       curSeq,
					Reason:           "ring_buffer_overflow",
				}
			}
			for _, ev := range events {
				if len(req.Mounts) == 0 || containsString(req.Mounts, ev.Mount) {
					replayEvents = append(replayEvents, ev)
				}
			}
			initialAckSeq = req.LastSeq
		}
	}

	sendBufCap := lm.cfg.RingBufferSize + 64
	if sendBufCap < 2048 {
		sendBufCap = 2048
	}

	sess := newClientSession(newRandomHexID(), req.ClientId, req.Mounts, initialAckSeq, sendBufCap)
	for _, ev := range replayEvents {
		sess.sendCh <- &cachev1.WatchServerMsg{
			Payload: &cachev1.WatchServerMsg_Event{Event: ev},
		}
	}

	lm.sessions[sess.id] = sess
	if lm.metrics != nil {
		lm.metrics.ActiveSessions.Set(float64(len(lm.sessions)))
	}

	resp := &cachev1.RegisteredResponse{
		SessionId:        sess.id,
		ServerInstanceId: lm.serverInstanceID,
		CurrentSeq:       curSeq,
		ReplayCount:      uint64(len(replayEvents)),
		ServerVersion:    version.Version,
		ServerCommit:     version.ShortCommit(),
	}
	return sess, resp, nil
}

// HandleHeartbeat updates the session's heartbeat timestamp and returns an ACK.
func (lm *LeaseManager) HandleHeartbeat(sessionID string, tsNs int64) (*cachev1.HeartbeatAck, error) {
	lm.mu.Lock()
	sess, ok := lm.sessions[sessionID]
	curSeq := lm.latestSeq
	lm.mu.Unlock()

	if !ok {
		return nil, status.Errorf(codes.NotFound, "unknown or expired session %q", sessionID)
	}
	sess.touchHeartbeat()
	return &cachev1.HeartbeatAck{
		TimestampNs: tsNs,
		CurrentSeq:  curSeq,
	}, nil
}

// HandleAck records an invalidation acknowledgment for the given session.
func (lm *LeaseManager) HandleAck(sessionID string, seq uint64) error {
	lm.mu.Lock()
	sess, ok := lm.sessions[sessionID]
	lm.mu.Unlock()

	if !ok {
		return status.Errorf(codes.NotFound, "unknown or expired session %q", sessionID)
	}
	sess.recordAck(seq)
	return nil
}

func containsString(slice []string, target string) bool {
	for _, item := range slice {
		if item == target {
			return true
		}
	}
	return false
}
