package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func TestMetricsRegistration(t *testing.T) {
	srvReg := prometheus.NewRegistry()
	srv := NewServerMetrics(srvReg)
	srv.ActiveSessions.Set(3)
	srv.LeaseEvictionsTotal.WithLabelValues("ack_timeout").Inc()
	srv.InvalidationBarrierSecs.Observe(0.012)
	srv.MutationsTotal.WithLabelValues("put", "ok").Inc()
	srv.MetadataEntries.WithLabelValues("img").Set(1000)
	srv.CurrentSeq.Set(42)

	if families, err := srvReg.Gather(); err != nil || len(families) != 6 {
		t.Fatalf("server Gather() len=%d err=%v, want 6", len(families), err)
	}

	cliReg := prometheus.NewRegistry()
	cli := NewClientMetrics(cliReg)
	cli.CacheHitsTotal.Inc()
	cli.CacheMissesTotal.Inc()
	cli.CacheEvictionsTotal.Inc()
	cli.CacheUsedBytes.Set(1024)
	cli.CacheEntries.Set(2)
	cli.DirtyBytes.Set(512)
	cli.ConnectionState.Set(1)
	cli.RPCLatencySecs.WithLabelValues("GetFile", "ok").Observe(0.005)
	cli.InvalidationAckDelaySecs.Observe(0.001)
	cli.ResyncsTotal.WithLabelValues("incremental").Inc()

	if families, err := cliReg.Gather(); err != nil || len(families) != 10 {
		t.Fatalf("client Gather() len=%d err=%v, want 10", len(families), err)
	}
}
