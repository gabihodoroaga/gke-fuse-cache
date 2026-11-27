package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
)

// ServerMetrics groups Prometheus collectors emitted by cache-server.
type ServerMetrics struct {
	ActiveSessions          prometheus.Gauge
	LeaseEvictionsTotal     *prometheus.CounterVec
	InvalidationBarrierSecs prometheus.Histogram
	MutationsTotal          *prometheus.CounterVec
	MetadataEntries         *prometheus.GaugeVec
	CurrentSeq              prometheus.Gauge
}

// NewServerMetrics registers all server collectors on reg.
func NewServerMetrics(reg prometheus.Registerer) *ServerMetrics {
	m := &ServerMetrics{
		ActiveSessions: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "fusecache",
			Subsystem: "server",
			Name:      "active_sessions",
			Help:      "Current number of connected FUSE client watch sessions.",
		}),
		LeaseEvictionsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "fusecache",
			Subsystem: "server",
			Name:      "lease_evictions_total",
			Help:      "Total number of client sessions evicted due to ACK or heartbeat timeouts.",
		}, []string{"reason"}),
		InvalidationBarrierSecs: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "fusecache",
			Subsystem: "server",
			Name:      "invalidation_barrier_duration_seconds",
			Help:      "Duration of synchronous peer invalidation barriers.",
			Buckets:   []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 0.8, 1.0, 2.0},
		}),
		MutationsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "fusecache",
			Subsystem: "server",
			Name:      "mutations_total",
			Help:      "Total number of filesystem mutations committed on the cache server.",
		}, []string{"op", "status"}),
		MetadataEntries: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "fusecache",
			Subsystem: "server",
			Name:      "metadata_entries",
			Help:      "Current number of entries indexed per export.",
		}, []string{"mount"}),
		CurrentSeq: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "fusecache",
			Subsystem: "server",
			Name:      "current_seq",
			Help:      "Latest monotonic mutation sequence number.",
		}),
	}
	if reg != nil {
		reg.MustRegister(
			m.ActiveSessions,
			m.LeaseEvictionsTotal,
			m.InvalidationBarrierSecs,
			m.MutationsTotal,
			m.MetadataEntries,
			m.CurrentSeq,
		)
	}
	return m
}

// ClientMetrics groups Prometheus collectors emitted by fuse-client.
type ClientMetrics struct {
	CacheHitsTotal           prometheus.Counter
	CacheMissesTotal         prometheus.Counter
	CacheEvictionsTotal      prometheus.Counter
	CacheUsedBytes           prometheus.Gauge
	CacheEntries             prometheus.Gauge
	DirtyBytes               prometheus.Gauge
	ConnectionState          prometheus.Gauge
	RPCLatencySecs           *prometheus.HistogramVec
	InvalidationAckDelaySecs prometheus.Histogram
	ResyncsTotal             *prometheus.CounterVec
}

// NewClientMetrics registers all client collectors on reg.
func NewClientMetrics(reg prometheus.Registerer) *ClientMetrics {
	m := &ClientMetrics{
		CacheHitsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "fusecache",
			Subsystem: "client",
			Name:      "cache_hits_total",
			Help:      "Total number of content cache hits served from RAM.",
		}),
		CacheMissesTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "fusecache",
			Subsystem: "client",
			Name:      "cache_misses_total",
			Help:      "Total number of content cache misses requiring a server fetch.",
		}),
		CacheEvictionsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "fusecache",
			Subsystem: "client",
			Name:      "cache_evictions_total",
			Help:      "Total number of LRU content cache evictions.",
		}),
		CacheUsedBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "fusecache",
			Subsystem: "client",
			Name:      "cache_used_bytes",
			Help:      "Current bytes consumed by the unified LRU content cache.",
		}),
		CacheEntries: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "fusecache",
			Subsystem: "client",
			Name:      "cache_entries",
			Help:      "Current number of files cached in the unified LRU.",
		}),
		DirtyBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "fusecache",
			Subsystem: "client",
			Name:      "dirty_buffer_bytes",
			Help:      "Current bytes held in open dirty write buffers.",
		}),
		ConnectionState: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "fusecache",
			Subsystem: "client",
			Name:      "connection_state",
			Help:      "Connection state (0=init_sync, 1=connected, 2=disconnected, 3=resyncing).",
		}),
		RPCLatencySecs: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "fusecache",
			Subsystem: "client",
			Name:      "rpc_duration_seconds",
			Help:      "Latency of gRPC calls from fuse-client to cache-server.",
			Buckets:   []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0},
		}, []string{"method", "status"}),
		InvalidationAckDelaySecs: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "fusecache",
			Subsystem: "client",
			Name:      "invalidation_apply_duration_seconds",
			Help:      "Time taken to apply userspace and kernel invalidations before sending ACK.",
			Buckets:   []float64{0.0001, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25},
		}),
		ResyncsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "fusecache",
			Subsystem: "client",
			Name:      "resyncs_total",
			Help:      "Total number of client resync operations by type (incremental or full).",
		}, []string{"type"}),
	}
	if reg != nil {
		reg.MustRegister(
			m.CacheHitsTotal,
			m.CacheMissesTotal,
			m.CacheEvictionsTotal,
			m.CacheUsedBytes,
			m.CacheEntries,
			m.DirtyBytes,
			m.ConnectionState,
			m.RPCLatencySecs,
			m.InvalidationAckDelaySecs,
			m.ResyncsTotal,
		)
	}
	return m
}
