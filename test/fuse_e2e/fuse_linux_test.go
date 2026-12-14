//go:build linux

package fuse_e2e

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	cachev1 "github.com/gabihodoroaga/gke-fuse-cache/api/proto/v1"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/client"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/client/fusefs"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/config"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/metrics"
	"github.com/gabihodoroaga/gke-fuse-cache/internal/server"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
)

type tcpServer struct {
	cfg     *config.ServerConfig
	storage *server.Storage
	leases  *server.LeaseManager
	lis     net.Listener
	srv     *grpc.Server
	addr    string
}

func startTCPServer(t *testing.T, dataDir string, addr string) *tcpServer {
	t.Helper()
	cfg := config.DefaultServerConfig()
	cfg.DataDir = dataDir
	cfg.Exports = []string{"img", "var-cache"}
	cfg.FsyncWrites = false
	cfg.ListenAddr = addr
	cfg.InvalidationAckTimeout = 800 * time.Millisecond
	cfg.LeaseTTL = 5 * time.Second
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}

	ts := &tcpServer{cfg: &cfg, addr: addr}
	ts.Start(t)
	t.Cleanup(ts.Stop)
	return ts
}

func (s *tcpServer) Start(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	st, err := server.NewStorage(ctx, s.cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	lm := server.NewLeaseManager(s.cfg, st.MetaIndex().CurrentSeq(), nil)
	lm.Start(ctx)

	lis, err := net.Listen("tcp", s.addr)
	if err != nil {
		lm.Close()
		t.Fatal(err)
	}
	s.addr = lis.Addr().String()
	srv := grpc.NewServer(grpc.MaxRecvMsgSize(8<<20), grpc.MaxSendMsgSize(8<<20))
	cachev1.RegisterCacheServiceServer(srv, server.NewGRPCService(st, lm))
	go func() { _ = srv.Serve(lis) }()

	s.storage = st
	s.leases = lm
	s.lis = lis
	s.srv = srv
}

func (s *tcpServer) Stop() {
	if s.leases != nil {
		s.leases.Close()
		s.leases = nil
	}
	if s.srv != nil {
		s.srv.Stop()
		s.srv = nil
	}
	if s.lis != nil {
		_ = s.lis.Close()
		s.lis = nil
	}
}

type mountedClient struct {
	cli    *client.Client
	mgr    *fusefs.Manager
	reg    *prometheus.Registry
	imgDir string
	vcDir  string
}

func mountTestClient(t *testing.T, id, serverAddr string, mutateCfg func(*config.ClientConfig)) *mountedClient {
	t.Helper()
	base := t.TempDir()
	imgDir := filepath.Join(base, "img")
	vcDir := filepath.Join(base, "var-cache")

	cfg := config.DefaultClientConfig()
	cfg.ClientID = id
	cfg.ServerAddr = serverAddr
	cfg.Mounts = []config.MountConfig{
		{Export: "img", MountPoint: imgDir},
		{Export: "var-cache", MountPoint: vcDir},
	}
	cfg.AllowOther = os.Geteuid() == 0
	cfg.UID = os.Getuid()
	cfg.GID = os.Getgid()
	cfg.RPCTimeout = 2 * time.Second
	cfg.HeartbeatInterval = 250 * time.Millisecond
	if mutateCfg != nil {
		mutateCfg(&cfg)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}

	reg := prometheus.NewRegistry()
	m := metrics.NewClientMetrics(reg)
	inv := fusefs.NewMultiMountInvalidator()
	cli, err := client.NewClient(&cfg, client.ClientOptions{
		Invalidator:         inv,
		Metrics:             m,
		ReconnectMinBackoff: 50 * time.Millisecond,
		ReconnectMaxBackoff: 200 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	mgr := fusefs.NewManager(&cfg, cli, inv, reg)

	ctx := context.Background()
	if err := cli.Start(ctx); err != nil {
		t.Fatal(err)
	}
	mountCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := mgr.MountAll(mountCtx); err != nil {
		_ = cli.Close()
		t.Fatal(err)
	}

	t.Cleanup(func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = mgr.UnmountAll(shutCtx)
		_ = cli.Close()
	})

	return &mountedClient{cli: cli, mgr: mgr, reg: reg, imgDir: imgDir, vcDir: vcDir}
}

func TestFusePosixCompliance(t *testing.T) {
	ts := startTCPServer(t, t.TempDir(), "127.0.0.1:0")
	mc := mountTestClient(t, "posix-1", ts.addr, nil)

	// MkdirAll + Create + Write + Read
	sub := filepath.Join(mc.imgDir, "a", "b")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	fPath := filepath.Join(sub, "test.txt")
	f, err := os.Create(fPath)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := f.WriteString("hello-fuse-posix"); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatalf("Flock LOCK_EX: %v", err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_UN); err != nil {
		t.Fatalf("Flock LOCK_UN: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	got, err := os.ReadFile(fPath)
	if err != nil || string(got) != "hello-fuse-posix" {
		t.Fatalf("ReadFile = %q, err=%v", got, err)
	}

	// Chmod, Chtimes, Chown (no-op)
	if err := os.Chmod(fPath, 0o640); err != nil {
		t.Fatalf("Chmod: %v", err)
	}
	wantTime := time.Date(2025, 6, 1, 10, 0, 0, 0, time.UTC)
	if err := os.Chtimes(fPath, wantTime, wantTime); err != nil {
		t.Fatalf("Chtimes: %v", err)
	}
	if err := os.Chown(fPath, 1234, 1234); err != nil {
		t.Fatalf("Chown no-op failed: %v", err)
	}
	st, err := os.Stat(fPath)
	if err != nil || st.Mode().Perm() != 0o640 || st.ModTime().Unix() != wantTime.Unix() {
		t.Fatalf("Stat after Setattr: err=%v mode=%o mtime=%v", err, st.Mode().Perm(), st.ModTime())
	}

	// Truncate
	if err := os.Truncate(fPath, 5); err != nil {
		t.Fatalf("Truncate: %v", err)
	}
	got, err = os.ReadFile(fPath)
	if err != nil || string(got) != "hello" {
		t.Fatalf("after Truncate got=%q err=%v", got, err)
	}

	// Symlink + Readlink
	linkPath := filepath.Join(sub, "link.txt")
	if err := os.Symlink("test.txt", linkPath); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	target, err := os.Readlink(linkPath)
	if err != nil || target != "test.txt" {
		t.Fatalf("Readlink = %q, err=%v", target, err)
	}

	// Rename + ReadDir + Remove
	renPath := filepath.Join(sub, "renamed.txt")
	if err := os.Rename(fPath, renPath); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	entries, err := os.ReadDir(sub)
	if err != nil || len(entries) != 2 {
		t.Fatalf("ReadDir len=%d err=%v", len(entries), err)
	}
	if err := os.Remove(linkPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(renPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(sub); err != nil {
		t.Fatal(err)
	}
}

func TestFusePrestaShopPatterns(t *testing.T) {
	ts := startTCPServer(t, t.TempDir(), "127.0.0.1:0")
	mc := mountTestClient(t, "prestashop", ts.addr, nil)

	// 1. Atomic write-to-temp + rename while old fd stays open.
	target := filepath.Join(mc.imgDir, "catalog.jpg")
	if err := os.WriteFile(target, []byte("version-1-image"), 0o644); err != nil {
		t.Fatal(err)
	}
	oldFD, err := os.Open(target)
	if err != nil {
		t.Fatal(err)
	}
	defer oldFD.Close()

	tmp := filepath.Join(mc.imgDir, "catalog.jpg.tmp")
	if err := os.WriteFile(tmp, []byte("version-2-image-updated"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, target); err != nil {
		t.Fatal(err)
	}

	oldBuf := make([]byte, 64)
	n, _ := oldFD.Read(oldBuf)
	if string(oldBuf[:n]) != "version-1-image" {
		t.Fatalf("open old fd read %q, want version-1-image", oldBuf[:n])
	}
	newBytes, err := os.ReadFile(target)
	if err != nil || string(newBytes) != "version-2-image-updated" {
		t.Fatalf("new open read %q, err=%v", newBytes, err)
	}

	// 2. Directory rename with 200 nested PHP files.
	prodDir := filepath.Join(mc.vcDir, "prod")
	for d := 0; d < 10; d++ {
		sub := filepath.Join(prodDir, fmt.Sprintf("twig_%02d", d))
		if err := os.MkdirAll(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		for f := 0; f < 20; f++ {
			if err := os.WriteFile(filepath.Join(sub, fmt.Sprintf("t_%02d.php", f)), []byte("<?php // ok"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	oldProd := filepath.Join(mc.vcDir, "prod_old")
	if err := os.Rename(prodDir, oldProd); err != nil {
		t.Fatalf("dir rename: %v", err)
	}
	if _, err := os.Stat(filepath.Join(prodDir, "twig_00", "t_00.php")); !os.IsNotExist(err) {
		t.Fatalf("expected old dir file ENOENT, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(oldProd, "twig_09", "t_19.php")); err != nil {
		t.Fatalf("expected moved dir file present, err=%v", err)
	}

	// 3. 10,000 cached stat() calls latency check.
	statFile := filepath.Join(oldProd, "twig_00", "t_00.php")
	_, _ = os.Stat(statFile) // warm kernel dentry
	start := time.Now()
	for i := 0; i < 10000; i++ {
		if _, err := os.Stat(statFile); err != nil {
			t.Fatal(err)
		}
	}
	avg := time.Since(start) / 10000
	t.Logf("average cached stat() latency over 10,000 calls: %s", avg)
}

func TestFuseMultiClientStrictCoherency(t *testing.T) {
	ts := startTCPServer(t, t.TempDir(), "127.0.0.1:0")
	c1 := mountTestClient(t, "pod-1", ts.addr, nil)
	c2 := mountTestClient(t, "pod-2", ts.addr, nil)
	c3 := mountTestClient(t, "pod-3", ts.addr, nil)

	// 1. Overwrite coherency with 0ms sleep.
	if err := os.WriteFile(filepath.Join(c1.imgDir, "product-1.jpg"), []byte("img-v1"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Warm both userspace LRU and Linux kernel page cache on c2 and c3.
	for _, mc := range []*mountedClient{c2, c3} {
		b, err := os.ReadFile(filepath.Join(mc.imgDir, "product-1.jpg"))
		if err != nil || string(b) != "img-v1" {
			t.Fatalf("warm read got %q err=%v", b, err)
		}
	}

	// Overwrite on c1; immediately (0ms sleep) read on c2 and c3.
	if err := os.WriteFile(filepath.Join(c1.imgDir, "product-1.jpg"), []byte("img-v2-updated"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, mc := range []*mountedClient{c2, c3} {
		b, err := os.ReadFile(filepath.Join(mc.imgDir, "product-1.jpg"))
		if err != nil || string(b) != "img-v2-updated" {
			t.Fatalf("stale read after overwrite on %s: got=%q err=%v", mc.imgDir, b, err)
		}
	}

	// 2. Unlink coherency with 0ms sleep.
	if err := os.Remove(filepath.Join(c1.imgDir, "product-1.jpg")); err != nil {
		t.Fatal(err)
	}
	for _, mc := range []*mountedClient{c2, c3} {
		if _, err := os.ReadFile(filepath.Join(mc.imgDir, "product-1.jpg")); !os.IsNotExist(err) {
			t.Fatalf("expected ENOENT after unlink on %s, got %v", mc.imgDir, err)
		}
	}

	// 3. Directory rename coherency with 0ms sleep.
	if err := os.MkdirAll(filepath.Join(c1.vcDir, "prod", "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(c1.vcDir, "prod", "sub", "cache.php"), []byte("<?php 1"), 0o644); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(c2.vcDir, "prod", "sub", "cache.php")); err != nil || string(b) != "<?php 1" {
		t.Fatalf("warm dir read got %q err=%v", b, err)
	}
	if err := os.Rename(filepath.Join(c1.vcDir, "prod"), filepath.Join(c1.vcDir, "prod_old")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(c2.vcDir, "prod", "sub", "cache.php")); !os.IsNotExist(err) {
		t.Fatalf("expected old dir ENOENT on c2, got %v", err)
	}
	if b, err := os.ReadFile(filepath.Join(c2.vcDir, "prod_old", "sub", "cache.php")); err != nil || string(b) != "<?php 1" {
		t.Fatalf("moved dir read on c2 got %q err=%v", b, err)
	}
}

func TestFuse128MBLimit(t *testing.T) {
	ts := startTCPServer(t, t.TempDir(), "127.0.0.1:0")
	mc := mountTestClient(t, "limit-1", ts.addr, func(c *config.ClientConfig) {
		c.CacheSize = 256 * config.MiB
		c.MaxDirtyBytes = 256 * config.MiB
	})

	f, err := os.Create(filepath.Join(mc.imgDir, "huge.bin"))
	if err != nil {
		t.Fatal(err)
	}
	chunk := make([]byte, 1024*1024) // 1 MiB
	for i := 0; i < 128; i++ {
		if _, err := f.Write(chunk); err != nil {
			_ = f.Close()
			t.Fatalf("write MiB %d failed: %v", i, err)
		}
	}
	// 128 MiB + 1 byte must fail with EFBIG.
	_, writeErr := f.Write([]byte{1})
	_ = f.Close()
	if !errors.Is(writeErr, syscall.EFBIG) {
		t.Fatalf("expected EFBIG on 128MiB+1 write, got %v", writeErr)
	}
}

func TestFuseServerKillNonBlocking(t *testing.T) {
	dataDir := t.TempDir()
	ts := startTCPServer(t, dataDir, "127.0.0.1:0")
	addr := ts.addr

	mc := mountTestClient(t, "failfast-1", addr, nil)
	if err := os.WriteFile(filepath.Join(mc.imgDir, "cached.jpg"), []byte("cached-ram"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(mc.imgDir, "uncached.jpg"), []byte("cold-disk"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Evict uncached.jpg from LRU while keeping cached.jpg warm.
	mc.cli.LRU().Delete("img", "uncached.jpg")
	if b, err := os.ReadFile(filepath.Join(mc.imgDir, "cached.jpg")); err != nil || string(b) != "cached-ram" {
		t.Fatalf("warm cached.jpg: got=%q err=%v", b, err)
	}

	// Kill server abruptly.
	ts.Stop()

	// Cached read continues serving from RAM.
	if b, err := os.ReadFile(filepath.Join(mc.imgDir, "cached.jpg")); err != nil || string(b) != "cached-ram" {
		t.Fatalf("stale-while-disconnected cached.jpg: got=%q err=%v", b, err)
	}

	// Cache miss and write must fail fast (<= 2.5s) without hanging.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		start := time.Now()
		_, err := os.ReadFile(filepath.Join(mc.imgDir, "uncached.jpg"))
		if err == nil || time.Since(start) > 2500*time.Millisecond {
			t.Errorf("uncached read err=%v dur=%s", err, time.Since(start))
		}
	}()
	go func() {
		defer wg.Done()
		start := time.Now()
		err := os.WriteFile(filepath.Join(mc.imgDir, "new.jpg"), []byte("fail"), 0o644)
		if err == nil || time.Since(start) > 2500*time.Millisecond {
			t.Errorf("write err=%v dur=%s", err, time.Since(start))
		}
	}()
	wg.Wait()

	// Restart server on same address and verify automatic recovery.
	ts.Start(t)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if err := os.WriteFile(filepath.Join(mc.imgDir, "recovered.jpg"), []byte("ok"), 0o644); err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if b, err := os.ReadFile(filepath.Join(mc.imgDir, "recovered.jpg")); err != nil || string(b) != "ok" {
		t.Fatalf("recovered read/write failed: got=%q err=%v", b, err)
	}
	_ = bytes.Equal(nil, nil)
}

func TestFuseTruncationAndInPlaceOverwriteCoherency(t *testing.T) {
	dataDir := t.TempDir()
	cfg := config.DefaultServerConfig()
	cfg.DataDir = dataDir
	cfg.Exports = []string{"img", "var-cache"}
	cfg.FsyncWrites = true
	cfg.ListenAddr = "127.0.0.1:0"
	cfg.InvalidationAckTimeout = 800 * time.Millisecond
	cfg.LeaseTTL = 5 * time.Second
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	ts := &tcpServer{cfg: &cfg, addr: "127.0.0.1:0"}
	ts.Start(t)
	t.Cleanup(ts.Stop)

	mutateClient := func(c *config.ClientConfig) {
		c.DirectIO = false
		c.AttrTimeout = 60 * time.Second
		c.EntryTimeout = 60 * time.Second
		c.MaxDirtyBytes = 128 * config.MiB
	}
	c1 := mountTestClient(t, "trunc-1", ts.addr, mutateClient)
	c2 := mountTestClient(t, "trunc-2", ts.addr, mutateClient)

	assertDisk := func(rel string, want []byte) {
		t.Helper()
		b, err := os.ReadFile(filepath.Join(dataDir, "var-cache", rel))
		if err != nil {
			t.Fatalf("server disk read %s: %v", rel, err)
		}
		if !bytes.Equal(b, want) {
			t.Fatalf("server disk %s len=%d, want len=%d", rel, len(b), len(want))
		}
	}

	// 1 & 2. Single-client and multi-client 20B -> 8B overwrite via os.WriteFile.
	p1 := filepath.Join(c1.vcDir, "overwrite.txt")
	p2 := filepath.Join(c2.vcDir, "overwrite.txt")
	v1 := []byte("0123456789ABCDEFGHIJ")
	v2 := []byte("abcdefgh")

	if err := os.WriteFile(p1, v1, 0o644); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(p2); err != nil || !bytes.Equal(b, v1) {
		t.Fatalf("c2 initial read: got=%q err=%v", b, err)
	}
	if err := os.WriteFile(p1, v2, 0o644); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(p1); err != nil || !bytes.Equal(b, v2) {
		t.Fatalf("c1 after overwrite: got=%q err=%v", b, err)
	}
	if st, err := os.Stat(p2); err != nil || st.Size() != int64(len(v2)) {
		t.Fatalf("c2 stat after overwrite: size=%d err=%v", st.Size(), err)
	}
	if b, err := os.ReadFile(p2); err != nil || !bytes.Equal(b, v2) {
		t.Fatalf("c2 read after overwrite: got=%q err=%v", b, err)
	}
	assertDisk("overwrite.txt", v2)

	// 3. Zero-byte truncation without Write(): Open(O_WRONLY|O_TRUNC) + Close, and os.Truncate(0).
	f, err := os.OpenFile(p1, os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if st, err := os.Stat(p2); err != nil || st.Size() != 0 {
		t.Fatalf("c2 stat after O_TRUNC+Close: size=%d err=%v", st.Size(), err)
	}
	assertDisk("overwrite.txt", nil)

	if err := os.WriteFile(p1, v1, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(p1, 0); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(p2); err != nil || len(b) != 0 {
		t.Fatalf("c2 after os.Truncate(0): got=%q err=%v", b, err)
	}
	assertDisk("overwrite.txt", nil)

	// 4. Shrink (20 -> 5), (*os.File).Truncate, and extend (5 -> 30 with zero fill).
	if err := os.WriteFile(p1, v1, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(p1, 5); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(p2); err != nil || string(b) != "01234" {
		t.Fatalf("c2 after shrink 20->5: got=%q err=%v", b, err)
	}
	assertDisk("overwrite.txt", []byte("01234"))

	fh, err := os.OpenFile(p1, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := fh.Truncate(30); err != nil {
		_ = fh.Close()
		t.Fatal(err)
	}
	if err := fh.Close(); err != nil {
		t.Fatal(err)
	}
	wantExt := make([]byte, 30)
	copy(wantExt, "01234")
	if b, err := os.ReadFile(p2); err != nil || !bytes.Equal(b, wantExt) {
		t.Fatalf("c2 after extend 5->30: got=%v err=%v", b, err)
	}
	assertDisk("overwrite.txt", wantExt)

	// 5. Multi-chunk XML-sized overwrite (310 KiB -> 309 KiB).
	xmlPath1 := filepath.Join(c1.vcDir, "sitemap.xml")
	xmlPath2 := filepath.Join(c2.vcDir, "sitemap.xml")
	bigOld := bytes.Repeat([]byte("<item>old-payload-0123456789</item>\n"), (310*1024)/36+1)[:310*1024]
	bigNew := bytes.Repeat([]byte("<item>new-payload-abcdefghij</item>\n"), (309*1024)/36+1)[:309*1024]

	if err := os.WriteFile(xmlPath1, bigOld, 0o644); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(xmlPath2); err != nil || !bytes.Equal(b, bigOld) {
		t.Fatalf("c2 initial XML mismatch: len=%d err=%v", len(b), err)
	}
	if err := os.WriteFile(xmlPath1, bigNew, 0o644); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(xmlPath1); err != nil || !bytes.Equal(b, bigNew) {
		t.Fatalf("c1 XML after overwrite mismatch: len=%d err=%v", len(b), err)
	}
	if b, err := os.ReadFile(xmlPath2); err != nil || !bytes.Equal(b, bigNew) {
		t.Fatalf("c2 XML after overwrite mismatch: len=%d err=%v", len(b), err)
	}
	assertDisk("sitemap.xml", bigNew)
}

func TestFuseSmartyConcurrentDeepDirectoryChurn(t *testing.T) {
	dataDir := t.TempDir()
	cfg := config.DefaultServerConfig()
	cfg.DataDir = dataDir
	cfg.Exports = []string{"img", "var-cache"}
	cfg.FsyncWrites = true
	cfg.ListenAddr = "127.0.0.1:0"
	cfg.InvalidationAckTimeout = 800 * time.Millisecond
	cfg.LeaseTTL = 5 * time.Second
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	ts := &tcpServer{cfg: &cfg, addr: "127.0.0.1:0"}
	ts.Start(t)
	t.Cleanup(ts.Stop)

	mutateClient := func(c *config.ClientConfig) {
		c.DirectIO = false
		c.AttrTimeout = 60 * time.Second
		c.EntryTimeout = 60 * time.Second
		c.RPCTimeout = 2 * time.Second
		c.HeartbeatInterval = 1 * time.Second
		c.MaxDirtyBytes = 128 * config.MiB
	}
	peers := []*mountedClient{
		mountTestClient(t, "smarty-pod-1", ts.addr, mutateClient),
		mountTestClient(t, "smarty-pod-2", ts.addr, mutateClient),
		mountTestClient(t, "smarty-pod-3", ts.addr, mutateClient),
	}

	// Phase A: Concurrent deep MkdirAll + atomic temp-write + rename on identical shared 12-level path.
	sharedRel := filepath.Join("smarty", "cache", "blocknewproducts_home", "20261214", "1", "1", "2", "1", "36", "d4", "f9", "31")
	var phaseAFail atomic.Int32
	var wg sync.WaitGroup
	for i := range peers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			mc := peers[idx]
			dir := filepath.Join(mc.vcDir, sharedRel)
			for iter := 0; iter < 15; iter++ {
				if err := os.MkdirAll(dir, 0o755); err != nil {
					phaseAFail.Add(1)
					t.Errorf("pod-%d phaseA MkdirAll(%s): %v", idx+1, dir, err)
					return
				}
				tmp := filepath.Join(dir, fmt.Sprintf("wrt_%d_%d.php", idx+1, iter))
				final := filepath.Join(dir, fmt.Sprintf("cache_%d_%d.php", idx+1, iter))
				payload := []byte(fmt.Sprintf("<?php // pod=%d iter=%d\n", idx+1, iter))
				if err := os.WriteFile(tmp, payload, 0o644); err != nil {
					phaseAFail.Add(1)
					t.Errorf("pod-%d phaseA WriteFile(%s): %v", idx+1, tmp, err)
					return
				}
				if err := os.Rename(tmp, final); err != nil {
					phaseAFail.Add(1)
					t.Errorf("pod-%d phaseA Rename(%s -> %s): %v", idx+1, tmp, final, err)
					return
				}
			}
		}(i)
	}
	wg.Wait()
	if phaseAFail.Load() != 0 {
		t.Fatalf("Phase A had %d failures", phaseAFail.Load())
	}

	// Verify cross-pod visibility of files written by peers in Phase A.
	for rIdx, reader := range peers {
		for wIdx := range peers {
			for iter := 0; iter < 15; iter++ {
				p := filepath.Join(reader.vcDir, sharedRel, fmt.Sprintf("cache_%d_%d.php", wIdx+1, iter))
				want := fmt.Sprintf("<?php // pod=%d iter=%d\n", wIdx+1, iter)
				got, err := os.ReadFile(p)
				if err != nil || string(got) != want {
					t.Fatalf("Phase A cross-read pod-%d reading pod-%d iter=%d: got=%q err=%v", rIdx+1, wIdx+1, iter, got, err)
				}
			}
		}
	}

	// Phase B: Concurrent deep Smarty MkdirAll + WriteFile + Remove + bottom-up Rmdir churn.
	buckets := []string{"f9", "fa"}
	leaves := []string{"31", "32"}
	var phaseBFail atomic.Int32
	for i := range peers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			mc := peers[idx]
			base36 := filepath.Join(mc.vcDir, "smarty", "cache", "blocknewproducts_home", "20261214", "1", "1", "2", "1", "36")
			for iter := 0; iter < 20; iter++ {
				bucket := buckets[iter%len(buckets)]
				leaf := leaves[(iter+idx)%len(leaves)]
				dir := filepath.Join(base36, "d4", bucket, leaf)
				file := filepath.Join(dir, fmt.Sprintf("churn_%d_%d.php", idx+1, iter))
				payload := []byte(fmt.Sprintf("<?php // churn pod=%d iter=%d\n", idx+1, iter))

				var wrote bool
				for attempt := 0; attempt < 5; attempt++ {
					if err := os.MkdirAll(dir, 0o755); err != nil {
						if errors.Is(err, syscall.ENOENT) {
							continue
						}
						phaseBFail.Add(1)
						t.Errorf("pod-%d phaseB MkdirAll(%s): %v", idx+1, dir, err)
						return
					}
					if err := os.WriteFile(file, payload, 0o644); err != nil {
						if errors.Is(err, syscall.ENOENT) {
							continue
						}
						phaseBFail.Add(1)
						t.Errorf("pod-%d phaseB WriteFile(%s): %v", idx+1, file, err)
						return
					}
					wrote = true
					break
				}
				if !wrote {
					phaseBFail.Add(1)
					t.Errorf("pod-%d phaseB failed to write %s after retries", idx+1, file)
					return
				}

				_ = os.Remove(file)
				_ = os.Remove(dir)
				_ = os.Remove(filepath.Join(base36, "d4", bucket))
				_ = os.Remove(filepath.Join(base36, "d4"))
			}
		}(i)
	}
	wg.Wait()
	if phaseBFail.Load() != 0 {
		t.Fatalf("Phase B had %d failures", phaseBFail.Load())
	}

	for i, mc := range peers {
		if mc.cli.State() != client.StateConnected {
			t.Fatalf("pod-%d state = %s, want StateConnected", i+1, mc.cli.State())
		}
		mfs, err := mc.reg.Gather()
		if err != nil {
			t.Fatal(err)
		}
		for _, mf := range mfs {
			if mf.GetName() == "fusecache_client_resyncs_total" {
				for _, m := range mf.GetMetric() {
					for _, lp := range m.GetLabel() {
						if lp.GetName() == "type" && lp.GetValue() == "full" && m.GetCounter().GetValue() > 0 {
							t.Fatalf("pod-%d triggered %v full resyncs, want 0", i+1, m.GetCounter().GetValue())
						}
					}
				}
			}
		}
	}
}
