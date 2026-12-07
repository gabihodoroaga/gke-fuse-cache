package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gabihodoroaga/gke-fuse-cache/internal/client"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/client/fusefs"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/config"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/logging"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/metrics"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/version"
	"github.com/prometheus/client_golang/prometheus"
)

func main() {
	logging.InitDefault(os.Stdout, &logging.Options{
		Level: logging.LevelFromEnv(os.LookupEnv),
	})

	cfgPath := flag.String("config", "", "Path to YAML configuration file")
	flag.Parse()

	slog.Info("fuse-client starting",
		"version", version.Version,
		"commit", version.ShortCommit(),
	)

	cfg, err := config.LoadClientConfig(*cfgPath, os.LookupEnv)
	if err != nil {
		slog.Error("load client config", "error", err)
		os.Exit(1)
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
		slog.Error("init client", "error", err)
		os.Exit(1)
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
				slog.Error("HTTP server error", "addr", cfg.HTTPAddr, "error", err)
			}
		}()
	}

	if err := cli.Start(ctx); err != nil {
		slog.Error("start client transport", "error", err)
		os.Exit(1)
	}

	slog.Info("fuse-client waiting for initial metadata sync", "server_addr", cfg.ServerAddr)
	if err := mgr.MountAll(ctx); err != nil {
		if ctx.Err() == nil {
			slog.Error("mount filesystems", "error", err)
			os.Exit(1)
		}
	} else {
		slog.Info("fuse-client mounted filesystems",
			"mounts", len(cfg.Mounts),
			"uid", cfg.UID,
			"gid", cfg.GID,
			"cache_size", cfg.CacheSize.String(),
		)
	}

	<-ctx.Done()
	slog.Info("fuse-client shutting down")

	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := mgr.UnmountAll(shutCtx); err != nil {
		slog.Warn("unmount warning", "error", err)
	}
	_ = cli.Close()
	if httpServer != nil {
		_ = httpServer.Shutdown(shutCtx)
	}
}
