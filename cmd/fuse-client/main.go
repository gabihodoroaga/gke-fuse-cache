package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gabihodoroaga/gke-fuse-cache/internal/client"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/client/fusefs"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/config"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

func main() {
	cfgPath := flag.String("config", "", "Path to YAML configuration file")
	flag.Parse()

	cfg, err := config.LoadClientConfig(*cfgPath, os.LookupEnv)
	if err != nil {
		log.Fatalf("load client config: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	reg := prometheus.NewRegistry()
	cliMetrics := metrics.NewClientMetrics(reg)
	inv := fusefs.NewMultiMountInvalidator()

	cli, err := client.NewClient(cfg, client.ClientOptions{
		Invalidator: inv,
		Metrics:     cliMetrics,
	})
	if err != nil {
		log.Fatalf("init client: %v", err)
	}

	mgr := fusefs.NewManager(cfg, cli, inv, reg)

	var httpServer *http.Server
	if cfg.HTTPAddr != "" {
		httpServer = &http.Server{
			Addr:              cfg.HTTPAddr,
			Handler:           mgr.HTTPHandler(),
			ReadHeaderTimeout: 5 * time.Second,
		}
		go func() {
			if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Printf("HTTP server error: %v", err)
			}
		}()
	}

	if err := cli.Start(ctx); err != nil {
		log.Fatalf("start client transport: %v", err)
	}

	log.Printf("fuse-client waiting for initial metadata sync from %s...", cfg.ServerAddr)
	if err := mgr.MountAll(ctx); err != nil {
		if ctx.Err() == nil {
			log.Fatalf("mount filesystems: %v", err)
		}
	} else {
		log.Printf("fuse-client mounted %d filesystems (uid=%d, gid=%d, cache=%s)",
			len(cfg.Mounts), cfg.UID, cfg.GID, cfg.CacheSize)
	}

	<-ctx.Done()
	log.Println("fuse-client shutting down...")

	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := mgr.UnmountAll(shutCtx); err != nil {
		log.Printf("unmount warning: %v", err)
	}
	_ = cli.Close()
	if httpServer != nil {
		_ = httpServer.Shutdown(shutCtx)
	}
}
