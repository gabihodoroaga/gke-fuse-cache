package loadgen

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLoadgenLocalDir(t *testing.T) {
	shared := t.TempDir()
	for _, sub := range []string{"img", "var-cache"} {
		if err := os.MkdirAll(filepath.Join(shared, sub), 0o755); err != nil {
			t.Fatal(err)
		}
	}

	rep, err := Run(context.Background(), Config{
		MountRoots:      []string{shared},
		SeedFiles:       40,
		Workers:         4,
		Duration:        600 * time.Millisecond,
		WriteRatio:      0.05,
		DirSwapInterval: 250 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("loadgen.Run: %v", err)
	}
	if rep.TotalOps == 0 || rep.Read.Count == 0 || rep.Write.Count == 0 {
		t.Fatalf("expected non-zero ops, got %+v", rep)
	}
	if rep.Errors != 0 || rep.StaleReads != 0 || rep.CorruptReads != 0 {
		t.Fatalf("unexpected coherency/IO errors: %+v", rep)
	}
}
