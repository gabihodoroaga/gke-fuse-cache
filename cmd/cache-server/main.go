package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	cachev1 "github.com/gabihodoroaga/gke-fuse-cache/api/proto/v1"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/config"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/metrics"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/server"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
)

func main() {
	cfgPath := flag.String("config", "", "Path to YAML configuration file")
	flag.Parse()

	cfg, err := config.LoadServerConfig(*cfgPath, os.LookupEnv)
	if err != nil {
		log.Fatalf("load server config: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	reg := prometheus.NewRegistry()
	srvMetrics := metrics.NewServerMetrics(reg)

	storage, err := server.NewStorage(ctx, cfg, srvMetrics)
	if err != nil {
		log.Fatalf("initialize storage: %v", err)
	}

	leases := server.NewLeaseManager(cfg, storage.MetaIndex().CurrentSeq(), srvMetrics)
	leases.Start(ctx)

	lis, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		log.Fatalf("listen gRPC %s: %v", cfg.ListenAddr, err)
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
				log.Printf("metrics HTTP server error: %v", err)
			}
		}()
	}

	go func() {
		log.Printf("cache-server listening on %s (exports=%v, instance=%s)", cfg.ListenAddr, cfg.Exports, leases.ServerInstanceID())
		if err := grpcServer.Serve(lis); err != nil {
			log.Printf("gRPC serve exited: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("cache-server shutting down...")
	leases.Close()
	grpcServer.GracefulStop()
	if httpServer != nil {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(shutCtx)
	}
}
