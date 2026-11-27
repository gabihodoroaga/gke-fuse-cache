package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	cachev1 "github.com/gabihodoroaga/gke-fuse-cache/api/proto/v1"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/config"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newTestStorage(t *testing.T, exports []string, fsync bool) *Storage {
	t.Helper()
	cfg := config.DefaultServerConfig()
	cfg.DataDir = t.TempDir()
	cfg.Exports = exports
	cfg.FsyncWrites = fsync
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate test config: %v", err)
	}
	reg := prometheus.NewRegistry()
	m := metrics.NewServerMetrics(reg)
	st, err := NewStorage(context.Background(), &cfg, m)
	if err != nil {
		t.Fatalf("NewStorage: %v", err)
	}
	return st
}

func readFileViaStorage(t *testing.T, st *Storage, mount, relPath string, chunkSize int) (*cachev1.MetaEntry, []byte, error) {
	t.Helper()
	var meta *cachev1.MetaEntry
	var buf bytes.Buffer
	err := st.GetFile(context.Background(), mount, relPath, chunkSize, func(chunk *cachev1.GetFileChunk) error {
		if chunk.Entry != nil {
			meta = chunk.Entry
		}
		if len(chunk.Data) > 0 {
			buf.Write(chunk.Data)
		}
		return nil
	})
	return meta, buf.Bytes(), err
}

func assertCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error with code %s, got nil", want)
	}
	if got := status.Code(err); got != want {
		t.Fatalf("got gRPC code %s (%v), want %s", got, err, want)
	}
}

func TestStorageCRUD(t *testing.T) {
	st := newTestStorage(t, []string{"img", "var-cache"}, true)
	ctx := context.Background()

	// Mkdir
	dirEntry, dirEv, err := st.Mkdir(ctx, "s1", "img", "p/1", 0o750)
	if err != nil {
		// Parent "p" doesn't exist yet -> NotFound.
		assertCode(t, err, codes.NotFound)
	}
	if _, _, err := st.Mkdir(ctx, "s1", "img", "p", 0o755); err != nil {
		t.Fatalf("Mkdir p: %v", err)
	}
	dirEntry, dirEv, err = st.Mkdir(ctx, "s1", "img", "p/1", 0o750)
	if err != nil {
		t.Fatalf("Mkdir p/1: %v", err)
	}
	if !dirEntry.IsDir || dirEntry.Mode&0o777 != 0o750 || dirEv.Kind != cachev1.InvalidationKind_INVALIDATION_KIND_MKDIR {
		t.Fatalf("unexpected Mkdir result: entry=%+v ev=%+v", dirEntry, dirEv)
	}

	// CreateFile (0 bytes) + GetFile
	emptyEntry, createEv, err := st.CreateFile(ctx, "s1", "img", "p/1/empty.jpg", 0o640, true)
	if err != nil {
		t.Fatalf("CreateFile: %v", err)
	}
	if emptyEntry.Size != 0 || emptyEntry.Mode&0o777 != 0o640 || createEv.Kind != cachev1.InvalidationKind_INVALIDATION_KIND_CREATE {
		t.Fatalf("unexpected CreateFile result: entry=%+v ev=%+v", emptyEntry, createEv)
	}
	gotMeta, gotBytes, err := readFileViaStorage(t, st, "img", "p/1/empty.jpg", 0)
	if err != nil || len(gotBytes) != 0 || gotMeta.Size != 0 {
		t.Fatalf("GetFile empty: meta=%+v len=%d err=%v", gotMeta, len(gotBytes), err)
	}

	// PutFile (multi-chunk) + GetFile
	payload := bytes.Repeat([]byte("prestashop-img-"), 2000) // 30,000 bytes
	mtime := time.Date(2026, 11, 20, 12, 0, 0, 123456000, time.UTC).UnixNano()
	putEntry, putEv, err := st.PutFile(ctx, "s1", "img", "p/1/product.jpg", 0o644, true, mtime, false, bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("PutFile: %v", err)
	}
	if putEntry.Size != uint64(len(payload)) || putEv.Kind != cachev1.InvalidationKind_INVALIDATION_KIND_PUT {
		t.Fatalf("unexpected PutFile result: entry=%+v ev=%+v", putEntry, putEv)
	}
	gotMeta, gotBytes, err = readFileViaStorage(t, st, "img", "p/1/product.jpg", 4096)
	if err != nil || !bytes.Equal(gotBytes, payload) || gotMeta.Version != putEntry.Version {
		t.Fatalf("GetFile multi-chunk mismatch: err=%v len=%d/%d ver=%d/%d", err, len(gotBytes), len(payload), gotMeta.Version, putEntry.Version)
	}

	// Overwrite with PutFile
	payload2 := []byte("updated-image-bytes")
	put2, _, err := st.PutFile(ctx, "s1", "img", "p/1/product.jpg", 0o600, false, 0, false, bytes.NewReader(payload2))
	if err != nil {
		t.Fatalf("PutFile overwrite: %v", err)
	}
	if put2.Version <= putEntry.Version {
		t.Fatalf("expected version to increase on overwrite: old=%d new=%d", putEntry.Version, put2.Version)
	}
	_, gotBytes, err = readFileViaStorage(t, st, "img", "p/1/product.jpg", 0)
	if err != nil || !bytes.Equal(gotBytes, payload2) {
		t.Fatalf("GetFile after overwrite: err=%v got=%q", err, gotBytes)
	}

	// Truncate shrink and grow
	truncEntry, truncEv, err := st.Truncate(ctx, "s1", "img", "p/1/product.jpg", 7)
	if err != nil || truncEntry.Size != 7 || truncEv.Kind != cachev1.InvalidationKind_INVALIDATION_KIND_TRUNCATE {
		t.Fatalf("Truncate shrink failed: entry=%+v err=%v", truncEntry, err)
	}
	_, gotBytes, err = readFileViaStorage(t, st, "img", "p/1/product.jpg", 0)
	if err != nil || string(gotBytes) != "updated" {
		t.Fatalf("after shrink got %q, err=%v", gotBytes, err)
	}
	truncEntry, _, err = st.Truncate(ctx, "s1", "img", "p/1/product.jpg", 12)
	if err != nil || truncEntry.Size != 12 {
		t.Fatalf("Truncate grow failed: entry=%+v err=%v", truncEntry, err)
	}

	// SetAttr (chmod + utimens)
	newMtime := time.Date(2025, 5, 1, 8, 30, 0, 0, time.UTC).UnixNano()
	attrEntry, attrEv, err := st.SetAttr(ctx, "s1", "img", "p/1/product.jpg", true, 0o640, true, newMtime)
	if err != nil || attrEntry.Mode&0o777 != 0o640 || attrEv.Kind != cachev1.InvalidationKind_INVALIDATION_KIND_SETATTR {
		t.Fatalf("SetAttr failed: entry=%+v ev=%+v err=%v", attrEntry, attrEv, err)
	}

	// Symlink
	symEntry, symEv, err := st.Symlink(ctx, "s1", "img", "p/1/latest.jpg", "product.jpg")
	if err != nil || !symEntry.IsSymlink || symEntry.SymlinkTarget != "product.jpg" || symEv.Kind != cachev1.InvalidationKind_INVALIDATION_KIND_SYMLINK {
		t.Fatalf("Symlink failed: entry=%+v ev=%+v err=%v", symEntry, symEv, err)
	}

	// Rmdir non-empty fails with FailedPrecondition (ENOTEMPTY)
	_, err = st.Rmdir(ctx, "s1", "img", "p/1")
	assertCode(t, err, codes.FailedPrecondition)

	// Unlink files + symlink, then Rmdir succeeds
	for _, p := range []string{"p/1/empty.jpg", "p/1/product.jpg", "p/1/latest.jpg"} {
		ev, err := st.Unlink(ctx, "s1", "img", p)
		if err != nil || ev.Kind != cachev1.InvalidationKind_INVALIDATION_KIND_UNLINK {
			t.Fatalf("Unlink(%q): ev=%+v err=%v", p, ev, err)
		}
	}
	if ev, err := st.Rmdir(ctx, "s1", "img", "p/1"); err != nil || ev.Kind != cachev1.InvalidationKind_INVALIDATION_KIND_RMDIR {
		t.Fatalf("Rmdir p/1: ev=%+v err=%v", ev, err)
	}

	// Snapshot check
	seq, entries, err := st.Snapshot([]string{"img"})
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if seq == 0 || len(entries) != 2 { // "" root + "p"
		t.Fatalf("unexpected snapshot seq=%d len=%d", seq, len(entries))
	}
}

func TestStartupOrphanTempCleanupAndIndex(t *testing.T) {
	dataDir := t.TempDir()
	imgDir := filepath.Join(dataDir, "img")
	if err := os.MkdirAll(filepath.Join(imgDir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(imgDir, "sub", "ok.jpg"), []byte("ok"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("ok.jpg", filepath.Join(imgDir, "sub", "link.jpg")); err != nil {
		t.Fatal(err)
	}
	orphan1 := filepath.Join(imgDir, ".fusecache-tmp-orphan1")
	orphan2 := filepath.Join(imgDir, "sub", ".fusecache-tmp-orphan2")
	if err := os.WriteFile(orphan1, []byte("junk"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(orphan2, []byte("junk2"), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := config.DefaultServerConfig()
	cfg.DataDir = dataDir
	cfg.Exports = []string{"img"}
	cfg.FsyncWrites = false

	st, err := NewStorage(context.Background(), &cfg, nil)
	if err != nil {
		t.Fatalf("NewStorage: %v", err)
	}

	if _, err := os.Stat(orphan1); !os.IsNotExist(err) {
		t.Fatalf("expected orphan1 to be removed, stat err=%v", err)
	}
	if _, err := os.Stat(orphan2); !os.IsNotExist(err) {
		t.Fatalf("expected orphan2 to be removed, stat err=%v", err)
	}

	_, entries, err := st.Snapshot(nil)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	// Expect: "", "sub", "sub/link.jpg", "sub/ok.jpg"
	if len(entries) != 4 {
		t.Fatalf("expected 4 entries, got %d: %+v", len(entries), entries)
	}
	linkMeta, ok := st.MetaIndex().Get("img", "sub/link.jpg")
	if !ok || !linkMeta.IsSymlink || linkMeta.SymlinkTarget != "ok.jpg" {
		t.Fatalf("unexpected symlink meta: ok=%v meta=%+v", ok, linkMeta)
	}
}

type failingReader struct {
	chunks int
}

func (f *failingReader) Read(p []byte) (int, error) {
	if f.chunks == 0 {
		f.chunks++
		copy(p, "partial-data")
		return len("partial-data"), nil
	}
	return 0, errors.New("simulated network stream abort")
}

func TestAtomicOverwriteAndOExcl(t *testing.T) {
	st := newTestStorage(t, []string{"img"}, false)
	ctx := context.Background()

	if _, _, err := st.PutFile(ctx, "s1", "img", "item.jpg", 0o644, false, 0, false, strings.NewReader("v1-original")); err != nil {
		t.Fatalf("initial PutFile: %v", err)
	}

	// Mid-stream reader failure must not overwrite original or leave temp files.
	if _, _, err := st.PutFile(ctx, "s1", "img", "item.jpg", 0o644, false, 0, false, &failingReader{}); err == nil {
		t.Fatal("expected error from failingReader")
	}

	_, got, err := readFileViaStorage(t, st, "img", "item.jpg", 0)
	if err != nil || string(got) != "v1-original" {
		t.Fatalf("original file corrupted after failed PutFile: got=%q err=%v", got, err)
	}

	// Verify zero .fusecache-tmp-* files remain on disk.
	entries, err := os.ReadDir(filepath.Join(st.cfg.DataDir, "img"))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), tempFilePrefix) {
			t.Fatalf("leftover temp file found: %s", e.Name())
		}
	}

	// O_EXCL checks for CreateFile and PutFile.
	_, _, err = st.CreateFile(ctx, "s1", "img", "item.jpg", 0o644, true)
	assertCode(t, err, codes.AlreadyExists)

	_, _, err = st.PutFile(ctx, "s1", "img", "item.jpg", 0o644, false, 0, true, strings.NewReader("v2"))
	assertCode(t, err, codes.AlreadyExists)
}

func TestDirectoryRenameSubtree(t *testing.T) {
	st := newTestStorage(t, []string{"var-cache"}, false)
	ctx := context.Background()

	for _, dir := range []string{"prod", "prod/twig", "prod/twig/a"} {
		if _, _, err := st.Mkdir(ctx, "s1", "var-cache", dir, 0o755); err != nil {
			t.Fatalf("Mkdir %s: %v", dir, err)
		}
	}
	if _, _, err := st.PutFile(ctx, "s1", "var-cache", "prod/twig/a/b.php", 0o644, false, 0, false, strings.NewReader("<?php return 'b';")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.PutFile(ctx, "s1", "var-cache", "prod/twig/a/c.php", 0o644, false, 0, false, strings.NewReader("<?php return 'c';")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.PutFile(ctx, "s1", "var-cache", "prod/container.php", 0o644, false, 0, false, strings.NewReader("<?php return 'container';")); err != nil {
		t.Fatal(err)
	}

	oldB, _ := st.MetaIndex().Get("var-cache", "prod/twig/a/b.php")

	// Rename prod -> prod_old
	renEntry, renEv, err := st.Rename(ctx, "s1", "var-cache", "prod", "prod_old")
	if err != nil {
		t.Fatalf("Rename dir: %v", err)
	}
	if !renEntry.IsDir || renEv.Kind != cachev1.InvalidationKind_INVALIDATION_KIND_RENAME_DIR || renEv.ReplacedTarget {
		t.Fatalf("unexpected rename event/entry: entry=%+v ev=%+v", renEntry, renEv)
	}

	// Old paths must return NotFound.
	if _, ok := st.MetaIndex().Get("var-cache", "prod/twig/a/b.php"); ok {
		t.Fatal("old path still present in MetaIndex")
	}
	_, _, err = readFileViaStorage(t, st, "var-cache", "prod/twig/a/b.php", 0)
	assertCode(t, err, codes.NotFound)

	// New paths must exist with intact inodes and contents.
	newB, ok := st.MetaIndex().Get("var-cache", "prod_old/twig/a/b.php")
	if !ok || newB.Ino != oldB.Ino {
		t.Fatalf("moved child missing or inode changed: ok=%v oldIno=%d new=%+v", ok, oldB.Ino, newB)
	}
	_, gotB, err := readFileViaStorage(t, st, "var-cache", "prod_old/twig/a/b.php", 0)
	if err != nil || string(gotB) != "<?php return 'b';" {
		t.Fatalf("GetFile moved child: got=%q err=%v", gotB, err)
	}

	children, ok := st.MetaIndex().ListChildren("var-cache", "prod_old/twig/a")
	if !ok || len(children) != 2 {
		t.Fatalf("ListChildren(prod_old/twig/a) ok=%v len=%d", ok, len(children))
	}

	// Renaming over an empty directory replaces it (ReplacedTarget=true).
	if _, _, err := st.Mkdir(ctx, "s1", "var-cache", "empty_target", 0o755); err != nil {
		t.Fatal(err)
	}
	_, repEv, err := st.Rename(ctx, "s1", "var-cache", "prod_old", "empty_target")
	if err != nil {
		t.Fatalf("Rename over empty dir: %v", err)
	}
	if !repEv.ReplacedTarget {
		t.Fatalf("expected ReplacedTarget=true when renaming over empty dir")
	}

	// Renaming over a non-empty directory fails with ENOTEMPTY.
	if _, _, err := st.Mkdir(ctx, "s1", "var-cache", "nonempty", 0o755); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.CreateFile(ctx, "s1", "var-cache", "nonempty/keep.txt", 0o644, true); err != nil {
		t.Fatal(err)
	}
	_, _, err = st.Rename(ctx, "s1", "var-cache", "empty_target", "nonempty")
	assertCode(t, err, codes.FailedPrecondition)
}

func TestMaxFileSizeEnforcement(t *testing.T) {
	st := newTestStorage(t, []string{"upload"}, false)
	ctx := context.Background()

	const maxBytes = 128 * int64(config.MiB)

	// Exact 128 MiB must succeed.
	entry, _, err := st.PutFile(ctx, "s1", "upload", "exact128.bin", 0o644, false, 0, false, io.LimitReader(zeroReader{}, maxBytes))
	if err != nil {
		t.Fatalf("PutFile 128MiB failed: %v", err)
	}
	if entry.Size != uint64(maxBytes) {
		t.Fatalf("entry.Size = %d, want %d", entry.Size, maxBytes)
	}

	// 128 MiB + 1 byte must fail with ResourceExhausted (EFBIG) and clean up temp file.
	_, _, err = st.PutFile(ctx, "s1", "upload", "over128.bin", 0o644, false, 0, false, io.LimitReader(zeroReader{}, maxBytes+1))
	assertCode(t, err, codes.ResourceExhausted)

	if _, ok := st.MetaIndex().Get("upload", "over128.bin"); ok {
		t.Fatal("over128.bin should not be in MetaIndex")
	}
	entries, err := os.ReadDir(filepath.Join(st.cfg.DataDir, "upload"))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), tempFilePrefix) {
			t.Fatalf("leftover temp file after EFBIG: %s", e.Name())
		}
	}

	// Truncate above 128 MiB must also fail with ResourceExhausted.
	_, _, err = st.Truncate(ctx, "s1", "upload", "exact128.bin", uint64(maxBytes+1))
	assertCode(t, err, codes.ResourceExhausted)
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

func TestPathTraversalBlocked(t *testing.T) {
	st := newTestStorage(t, []string{"img"}, false)
	ctx := context.Background()

	badPaths := []string{
		"../secret",
		"img/../../etc/passwd",
		"/etc/passwd",
		"sub/../../outside",
		".fusecache-tmp-inject",
		`a\b`,
		"bad\x00name",
	}

	for _, p := range badPaths {
		_, _, err := st.PutFile(ctx, "s1", "img", p, 0o644, false, 0, false, strings.NewReader("x"))
		assertCode(t, err, codes.PermissionDenied)

		_, _, err = readFileViaStorage(t, st, "img", p, 0)
		assertCode(t, err, codes.PermissionDenied)

		_, err = st.Unlink(ctx, "s1", "img", p)
		assertCode(t, err, codes.PermissionDenied)
	}

	// Symlink parent escape guard: create escape -> /etc, then try accessing escape/passwd.
	outsideDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(outsideDir, "secret.txt"), []byte("topsecret"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.Symlink(ctx, "s1", "img", "escape", outsideDir); err != nil {
		t.Fatalf("Symlink escape: %v", err)
	}

	_, _, err := readFileViaStorage(t, st, "img", "escape/secret.txt", 0)
	assertCode(t, err, codes.PermissionDenied)

	_, _, err = st.PutFile(ctx, "s1", "img", "escape/pwn.txt", 0o644, false, 0, false, strings.NewReader("pwn"))
	assertCode(t, err, codes.PermissionDenied)
}

func TestConcurrencyRace(t *testing.T) {
	st := newTestStorage(t, []string{"img"}, false)
	ctx := context.Background()

	if _, _, err := st.Mkdir(ctx, "init", "img", "shared", 0o755); err != nil {
		t.Fatal(err)
	}

	const workers = 50
	var wg sync.WaitGroup
	errs := make(chan error, workers*10)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			sess := fmt.Sprintf("sess-%d", id)
			fileA := fmt.Sprintf("shared/f-%d.txt", id)
			fileB := fmt.Sprintf("shared/f-%d-renamed.txt", id)

			if _, _, err := st.PutFile(ctx, sess, "img", fileA, 0o644, false, 0, false, strings.NewReader(fmt.Sprintf("data-%d", id))); err != nil {
				errs <- fmt.Errorf("worker %d PutFile: %w", id, err)
				return
			}
			if _, data, err := readFileViaStorage(t, st, "img", fileA, 0); err != nil || string(data) != fmt.Sprintf("data-%d", id) {
				errs <- fmt.Errorf("worker %d GetFile: got=%q err=%w", id, data, err)
				return
			}
			if _, _, err := st.SetAttr(ctx, sess, "img", fileA, true, 0o640, false, 0); err != nil {
				errs <- fmt.Errorf("worker %d SetAttr: %w", id, err)
				return
			}
			if _, _, err := st.Truncate(ctx, sess, "img", fileA, 4); err != nil {
				errs <- fmt.Errorf("worker %d Truncate: %w", id, err)
				return
			}
			if _, _, err := st.Rename(ctx, sess, "img", fileA, fileB); err != nil {
				errs <- fmt.Errorf("worker %d Rename: %w", id, err)
				return
			}
			if _, _, err := st.Snapshot([]string{"img"}); err != nil {
				errs <- fmt.Errorf("worker %d Snapshot: %w", id, err)
				return
			}
		}(w)
	}

	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	_, entries, err := st.Snapshot([]string{"img"})
	if err != nil {
		t.Fatal(err)
	}
	// Expect: "" root + "shared" + 50 renamed files = 52 entries.
	if len(entries) != workers+2 {
		t.Fatalf("expected %d entries, got %d", workers+2, len(entries))
	}
}

func BenchmarkStartupScan40kFiles(b *testing.B) {
	dataDir := b.TempDir()
	exportDir := filepath.Join(dataDir, "img")
	if err := os.MkdirAll(exportDir, 0o755); err != nil {
		b.Fatal(err)
	}

	// Generate 40,000 small files across 200 directories (200 files each).
	const dirs = 200
	const filesPerDir = 200
	payload := []byte("small-prestashop-asset")
	for d := 0; d < dirs; d++ {
		sub := filepath.Join(exportDir, fmt.Sprintf("d%03d", d))
		if err := os.MkdirAll(sub, 0o755); err != nil {
			b.Fatal(err)
		}
		for f := 0; f < filesPerDir; f++ {
			if err := os.WriteFile(filepath.Join(sub, fmt.Sprintf("f%03d.jpg", f)), payload, 0o644); err != nil {
				b.Fatal(err)
			}
		}
	}

	cfg := config.DefaultServerConfig()
	cfg.DataDir = dataDir
	cfg.Exports = []string{"img"}
	cfg.FsyncWrites = false

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		runtime.GC()
		var before runtime.MemStats
		runtime.ReadMemStats(&before)

		start := time.Now()
		st, err := NewStorage(context.Background(), &cfg, nil)
		elapsed := time.Since(start)
		if err != nil {
			b.Fatalf("NewStorage: %v", err)
		}

		runtime.GC()
		var after runtime.MemStats
		runtime.ReadMemStats(&after)

		var heapDeltaMB float64
		if after.HeapAlloc > before.HeapAlloc {
			heapDeltaMB = float64(after.HeapAlloc-before.HeapAlloc) / (1024 * 1024)
		}

		if got := st.MetaIndex().MountEntryCount("img"); got != dirs*filesPerDir+dirs+1 {
			b.Fatalf("indexed %d entries, want %d", got, dirs*filesPerDir+dirs+1)
		}

		b.ReportMetric(float64(elapsed.Milliseconds()), "scan_ms")
		b.ReportMetric(heapDeltaMB, "heap_mb")
		b.Logf("40k startup scan: %s, live heap delta: %.2f MiB", elapsed, heapDeltaMB)

		if heapDeltaMB > 40.0 {
			b.Fatalf("metadata heap delta %.2f MiB exceeds 40 MiB budget", heapDeltaMB)
		}
		if elapsed > 2*time.Second {
			b.Logf("warning: scan took %s (>1s target, may be filesystem-dependent)", elapsed)
		}
	}
}

func TestMetaIndexMonotonicInodesNeverReused(t *testing.T) {
	st := newTestStorage(t, []string{"img"}, false)
	ctx := context.Background()

	c1, _, err := st.CreateFile(ctx, "s1", "img", "a.jpg", 0o644, true)
	if err != nil {
		t.Fatalf("CreateFile a.jpg: %v", err)
	}
	if c1.Ino <= 1 {
		t.Fatalf("expected synthetic Ino > 1, got %d", c1.Ino)
	}

	p1, _, err := st.PutFile(ctx, "s1", "img", "a.jpg", 0o644, false, 0, false, strings.NewReader("v1"))
	if err != nil {
		t.Fatalf("PutFile a.jpg: %v", err)
	}
	if p1.Ino != c1.Ino {
		t.Fatalf("in-place PutFile changed Ino: got %d, want %d", p1.Ino, c1.Ino)
	}

	// Verify GetFile returns synthetic Ino matching MetaIndex.
	entry, data, err := readFileViaStorage(t, st, "img", "a.jpg", 0)
	if err != nil || string(data) != "v1" {
		t.Fatalf("readFileViaStorage: err=%v data=%q", err, data)
	}
	if entry.Ino != c1.Ino {
		t.Fatalf("GetFile Ino mismatch: got %d, want %d", entry.Ino, c1.Ino)
	}

	// Create target b.jpg, then rename a.jpg -> b.jpg: b.jpg gets a.jpg's Ino.
	b1, _, err := st.CreateFile(ctx, "s1", "img", "b.jpg", 0o644, true)
	if err != nil {
		t.Fatalf("CreateFile b.jpg: %v", err)
	}
	if b1.Ino <= c1.Ino {
		t.Fatalf("expected strictly increasing Ino for b.jpg: b1=%d c1=%d", b1.Ino, c1.Ino)
	}
	ren, _, err := st.Rename(ctx, "s1", "img", "a.jpg", "b.jpg")
	if err != nil {
		t.Fatalf("Rename a.jpg -> b.jpg: %v", err)
	}
	if ren.Ino != c1.Ino {
		t.Fatalf("Rename did not preserve source Ino: got %d, want %d", ren.Ino, c1.Ino)
	}

	// Unlink b.jpg and recreate b.jpg: must get a brand new never-reused Ino.
	if _, err := st.Unlink(ctx, "s1", "img", "b.jpg"); err != nil {
		t.Fatalf("Unlink b.jpg: %v", err)
	}
	b2, _, err := st.CreateFile(ctx, "s1", "img", "b.jpg", 0o644, true)
	if err != nil {
		t.Fatalf("recreate CreateFile b.jpg: %v", err)
	}
	if b2.Ino <= b1.Ino || b2.Ino == c1.Ino {
		t.Fatalf("expected fresh strictly higher Ino after Unlink+Create: b2=%d b1=%d c1=%d", b2.Ino, b1.Ino, c1.Ino)
	}
}
