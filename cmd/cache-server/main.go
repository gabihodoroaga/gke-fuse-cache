package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	cachev1 "github.com/gabihodoroaga/gke-fuse-cache/api/proto/v1"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/config"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/logging"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/metrics"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/server"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/version"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
)

func main() {
	logging.InitDefault(os.Stdout, &logging.Options{
		Level: logging.LevelFromEnv(os.LookupEnv),
	})

	cfgPath := flag.String("config", "", "Path to YAML configuration file")
	flag.Parse()

	slog.Info("cache-server starting",
		"version", version.Version,
		"commit", version.ShortCommit(),
	)

	cfg, err := config.LoadServerConfig(*cfgPath, os.LookupEnv)
	if err != nil {
		slog.Error("load server config", "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	reg := prometheus.NewRegistry()
	srvMetrics := metrics.NewServerMetrics(reg)

	storage, err := server.NewStorage(ctx, cfg, srvMetrics)
	if err != nil {
		slog.Error("initialize storage", "error", err)
		os.Exit(1)
	}

	leases := server.NewLeaseManager(cfg, storage.MetaIndex().CurrentSeq(), srvMetrics)
	leases.Start(ctx)

	lis, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		slog.Error("listen gRPC", "addr", cfg.ListenAddr, "error", err)
		os.Exit(1)
	}

	grpcServer := grpc.NewServer(
		grpc.MaxRecvMsgSize(8<<20),
		grpc.MaxSendMsgSize(8<<20),
	)
	cachev1.RegisterCacheServiceServer(grpcServer, server.NewGRPCService(storage, leases))

	var httpServer *http.Server
	if cfg.MetricsAddr != "" {
		mux := http.NewServeMux()
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok\n"))
		})
		mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
		httpServer = &http.Server{
			Addr:              cfg.MetricsAddr,
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
		}
		go func() {
			if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				slog.Error("metrics HTTP server error", "addr", cfg.MetricsAddr, "error", err)
			}
		}()
	}

	go func() {
		slog.Info("cache-server listening",
			"addr", cfg.ListenAddr,
			"exports", cfg.Exports,
			"instance", leases.ServerInstanceID(),
			"version", version.Version,
			"commit", version.ShortCommit(),
		)
		if err := grpcServer.Serve(lis); err != nil {
			slog.Error("gRPC serve exited", "error", err)
		}
	}()

	<-ctx.Done()
	slog.Info("cache-server shutting down")
	leases.Close()
	grpcServer.GracefulStop()
	if httpServer != nil {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(shutCtx)
	}
}
