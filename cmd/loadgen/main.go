package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/gabihodoroaga/gke-fuse-cache/internal/loadgen"
)

func main() {
	mountsFlag := flag.String("mounts", "", "Comma-separated list of pod mount root directories (each containing img/ and var-cache/)")
	seedFiles := flag.Int("seed-files", 400, "Number of seed files to generate")
	workers := flag.Int("workers", 16, "Number of concurrent worker goroutines")
	duration := flag.Duration("duration", 10*time.Second, "Benchmark duration")
	writeRatio := flag.Float64("write-ratio", 0.02, "Fraction of operations that are atomic writes (0.0-1.0)")
	dirSwapInterval := flag.Duration("dir-swap-interval", 2*time.Second, "Interval between var-cache/prod directory swaps (0 to disable)")
	assertZero := flag.Bool("assert-zero-errors", false, "Exit non-zero if any error, stale read, or corrupt read occurs")
	flag.Parse()

	var roots []string
	for _, s := range strings.Split(*mountsFlag, ",") {
		if t := strings.TrimSpace(s); t != "" {
			roots = append(roots, t)
		}
	}
	if len(roots) == 0 {
		log.Fatal("--mounts is required (e.g., --mounts=/mnt/pod1,/mnt/pod2)")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	rep, err := loadgen.Run(ctx, loadgen.Config{
		MountRoots:      roots,
		SeedFiles:       *seedFiles,
		Workers:         *workers,
		Duration:        *duration,
		WriteRatio:      *writeRatio,
		DirSwapInterval: *dirSwapInterval,
	})
	if err != nil {
		log.Fatalf("loadgen failed: %v", err)
	}

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(rep)

	if *assertZero && (rep.Errors > 0 || rep.StaleReads > 0 || rep.CorruptReads > 0) {
		fmt.Fprintf(os.Stderr, "ASSERTION FAILED: errors=%d stale=%d corrupt=%d\n",
			rep.Errors, rep.StaleReads, rep.CorruptReads)
		os.Exit(1)
	}
}
