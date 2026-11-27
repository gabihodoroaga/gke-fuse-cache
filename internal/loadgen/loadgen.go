package loadgen

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Config configures the PrestaShop I/O load generator and coherency verifier.
type Config struct {
	MountRoots      []string
	SeedFiles       int
	Workers         int
	Duration        time.Duration
	WriteRatio      float64
	DirSwapInterval time.Duration
}

// Percentiles summarizes latency distribution in milliseconds.
type Percentiles struct {
	Count int64   `json:"count"`
	P50Ms float64 `json:"p50_ms"`
	P95Ms float64 `json:"p95_ms"`
	P99Ms float64 `json:"p99_ms"`
}

// Report summarizes throughput, latency percentiles, and coherency checks.
type Report struct {
	DurationSec  float64     `json:"duration_sec"`
	TotalOps     int64       `json:"total_ops"`
	OpsPerSec    float64     `json:"ops_per_sec"`
	Stat         Percentiles `json:"stat"`
	Read         Percentiles `json:"read"`
	Write        Percentiles `json:"write"`
	DirSwaps     int64       `json:"dir_swaps"`
	SwapMisses   int64       `json:"swap_misses"`
	StaleReads   int64       `json:"stale_reads"`
	CorruptReads int64       `json:"corrupt_reads"`
	Errors       int64       `json:"errors"`
	ErrorSamples []string    `json:"error_samples,omitempty"`
}

func makePayload(ver uint64, seed int) []byte {
	body := fmt.Sprintf("prestashop-asset-seed-%d-ver-%d-%s", seed, ver, strings.Repeat("x", 128))
	sum := sha256.Sum256([]byte(body))
	return []byte(fmt.Sprintf("ver=%d|sha256=%s|body=%s", ver, hex.EncodeToString(sum[:]), body))
}

func verifyPayload(raw []byte) (uint64, bool) {
	s := string(raw)
	if !strings.HasPrefix(s, "ver=") {
		return 0, false
	}
	parts := strings.SplitN(s, "|", 3)
	if len(parts) != 3 || !strings.HasPrefix(parts[1], "sha256=") || !strings.HasPrefix(parts[2], "body=") {
		return 0, false
	}
	ver, err := strconv.ParseUint(strings.TrimPrefix(parts[0], "ver="), 10, 64)
	if err != nil {
		return 0, false
	}
	wantHex := strings.TrimPrefix(parts[1], "sha256=")
	body := strings.TrimPrefix(parts[2], "body=")
	sum := sha256.Sum256([]byte(body))
	if hex.EncodeToString(sum[:]) != wantHex {
		return 0, false
	}
	return ver, true
}

type imgTarget struct {
	relPath string
	mu      sync.Mutex
	ver     uint64
}

type latRecorder struct {
	mu      sync.Mutex
	samples []int64 // nanoseconds
}

func (l *latRecorder) add(d time.Duration) {
	l.mu.Lock()
	l.samples = append(l.samples, d.Nanoseconds())
	l.mu.Unlock()
}

func (l *latRecorder) percentiles() Percentiles {
	l.mu.Lock()
	cp := make([]int64, len(l.samples))
	copy(cp, l.samples)
	l.mu.Unlock()

	if len(cp) == 0 {
		return Percentiles{}
	}
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	pick := func(p float64) float64 {
		idx := int(float64(len(cp)-1) * p)
		return float64(cp[idx]) / 1e6
	}
	return Percentiles{
		Count: int64(len(cp)),
		P50Ms: pick(0.50),
		P95Ms: pick(0.95),
		P99Ms: pick(0.99),
	}
}

// Run seeds files via MountRoots[0], executes the PrestaShop I/O mix across
// all MountRoots, and returns a Report.
func Run(ctx context.Context, cfg Config) (*Report, error) {
	if len(cfg.MountRoots) == 0 {
		return nil, errors.New("at least one mount root is required")
	}
	if cfg.SeedFiles <= 0 {
		cfg.SeedFiles = 100
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 8
	}
	if cfg.Duration <= 0 {
		cfg.Duration = 5 * time.Second
	}
	if cfg.WriteRatio < 0 || cfg.WriteRatio > 1 {
		cfg.WriteRatio = 0.02
	}

	primary := cfg.MountRoots[0]
	imgCount := cfg.SeedFiles / 2
	if imgCount < 10 {
		imgCount = 10
	}
	cacheCount := cfg.SeedFiles - imgCount
	if cacheCount < 10 {
		cacheCount = 10
	}

	// 1. Seed img/ and var-cache/prod/ on primary mount.
	imgTargets := make([]*imgTarget, imgCount)
	for i := 0; i < imgCount; i++ {
		dir := filepath.Join(primary, "img", "p", fmt.Sprintf("%02d", i%20))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("seed mkdir %s: %w", dir, err)
		}
		rel := filepath.Join("p", fmt.Sprintf("%02d", i%20), fmt.Sprintf("f_%04d.jpg", i))
		full := filepath.Join(primary, "img", rel)
		if err := os.WriteFile(full, makePayload(1, i), 0o644); err != nil {
			return nil, fmt.Errorf("seed write %s: %w", full, err)
		}
		imgTargets[i] = &imgTarget{relPath: rel, ver: 1}
	}

	cacheRels := make([]string, cacheCount)
	for i := 0; i < cacheCount; i++ {
		dir := filepath.Join(primary, "var-cache", "prod", fmt.Sprintf("twig_%02d", i%10))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("seed cache mkdir %s: %w", dir, err)
		}
		rel := filepath.Join("twig_%02d", fmt.Sprintf("t_%04d.php", i))
		rel = fmt.Sprintf("twig_%02d/t_%04d.php", i%10, i)
		full := filepath.Join(primary, "var-cache", "prod", rel)
		if err := os.WriteFile(full, makePayload(1, 100000+i), 0o644); err != nil {
			return nil, fmt.Errorf("seed cache write %s: %w", full, err)
		}
		cacheRels[i] = rel
	}

	var (
		statLat  latRecorder
		readLat  latRecorder
		writeLat latRecorder

		dirSwaps     atomic.Int64
		swapMisses   atomic.Int64
		staleReads   atomic.Int64
		corruptReads atomic.Int64
		errCount     atomic.Int64
		errMu        sync.Mutex
		errSamples   []string
	)

	recordErr := func(msg string) {
		errCount.Add(1)
		errMu.Lock()
		if len(errSamples) < 10 {
			errSamples = append(errSamples, msg)
		}
		errMu.Unlock()
	}

	runCtx, cancel := context.WithTimeout(ctx, cfg.Duration)
	defer cancel()

	var wg sync.WaitGroup

	// Optional periodic Symfony cache swapper.
	if cfg.DirSwapInterval > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ticker := time.NewTicker(cfg.DirSwapInterval)
			defer ticker.Stop()
			var gen uint64 = 2
			for {
				select {
				case <-runCtx.Done():
					return
				case <-ticker.C:
					swapRoot := cfg.MountRoots[int(gen)%len(cfg.MountRoots)]
					vcRoot := filepath.Join(swapRoot, "var-cache")
					nextDir := filepath.Join(vcRoot, "prod_next")
					prodDir := filepath.Join(vcRoot, "prod")
					oldDir := filepath.Join(vcRoot, "prod_old")

					_ = os.RemoveAll(nextDir)
					_ = os.RemoveAll(oldDir)

					ok := true
					for i, rel := range cacheRels {
						dst := filepath.Join(nextDir, rel)
						if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
							recordErr(fmt.Sprintf("swap mkdir: %v", err))
							ok = false
							break
						}
						if err := os.WriteFile(dst, makePayload(gen, 100000+i), 0o644); err != nil {
							recordErr(fmt.Sprintf("swap write: %v", err))
							ok = false
							break
						}
					}
					if !ok {
						continue
					}
					_ = os.Rename(prodDir, oldDir)
					if err := os.Rename(nextDir, prodDir); err != nil {
						recordErr(fmt.Sprintf("swap rename next->prod: %v", err))
						continue
					}
					_ = os.RemoveAll(oldDir)
					dirSwaps.Add(1)
					gen++
				}
			}
		}()
	}

	// Worker goroutines executing 98% reads + stat() storms and 2% atomic writes.
	start := time.Now()
	for w := 0; w < cfg.Workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(workerID)*997))
			var tmpSeq uint64

			for runCtx.Err() == nil {
				root := cfg.MountRoots[rng.Intn(len(cfg.MountRoots))]
				if rng.Float64() < cfg.WriteRatio {
					idx := rng.Intn(len(imgTargets))
					tgt := imgTargets[idx]
					tgt.mu.Lock()
					newVer := tgt.ver + 1
					payload := makePayload(newVer, idx)
					tmpSeq++
					tmpPath := filepath.Join(root, "img", fmt.Sprintf(".loadgen-tmp-%d-%d", workerID, tmpSeq))
					dstPath := filepath.Join(root, "img", tgt.relPath)

					wStart := time.Now()
					err := os.WriteFile(tmpPath, payload, 0o644)
					if err == nil {
						err = os.Rename(tmpPath, dstPath)
					} else {
						_ = os.Remove(tmpPath)
					}
					writeLat.add(time.Since(wStart))

					if err != nil {
						tgt.mu.Unlock()
						recordErr(fmt.Sprintf("write %s: %v", dstPath, err))
						continue
					}
					tgt.ver = newVer

					// Immediately (0ms sleep) verify every peer mount sees newVer.
					for _, peerRoot := range cfg.MountRoots {
						peerPath := filepath.Join(peerRoot, "img", tgt.relPath)
						got, rerr := os.ReadFile(peerPath)
						if rerr != nil {
							recordErr(fmt.Sprintf("peer read %s: %v", peerPath, rerr))
							continue
						}
						gotVer, valid := verifyPayload(got)
						if !valid {
							corruptReads.Add(1)
						} else if gotVer != newVer {
							staleReads.Add(1)
						} else if !bytes.Equal(got, payload) {
							corruptReads.Add(1)
						}
					}
					tgt.mu.Unlock()
					continue
				}

				// Read + stat() storm (half img/, half var-cache/prod/).
				if rng.Intn(2) == 0 {
					tgt := imgTargets[rng.Intn(len(imgTargets))]
					p := filepath.Join(root, "img", tgt.relPath)
					sStart := time.Now()
					_, serr := os.Stat(p)
					statLat.add(time.Since(sStart))
					if serr != nil {
						recordErr(fmt.Sprintf("stat img %s: %v", p, serr))
						continue
					}

					rStart := time.Now()
					got, rerr := os.ReadFile(p)
					readLat.add(time.Since(rStart))
					if rerr != nil {
						recordErr(fmt.Sprintf("read img %s: %v", p, rerr))
						continue
					}
					if _, ok := verifyPayload(got); !ok {
						corruptReads.Add(1)
					}
				} else {
					rel := cacheRels[rng.Intn(len(cacheRels))]
					p := filepath.Join(root, "var-cache", "prod", rel)
					sStart := time.Now()
					_, serr := os.Stat(p)
					statLat.add(time.Since(sStart))
					if serr != nil {
						if os.IsNotExist(serr) && cfg.DirSwapInterval > 0 {
							swapMisses.Add(1)
							continue
						}
						recordErr(fmt.Sprintf("stat cache %s: %v", p, serr))
						continue
					}

					rStart := time.Now()
					got, rerr := os.ReadFile(p)
					readLat.add(time.Since(rStart))
					if rerr != nil {
						if os.IsNotExist(rerr) && cfg.DirSwapInterval > 0 {
							swapMisses.Add(1)
							continue
						}
						recordErr(fmt.Sprintf("read cache %s: %v", p, rerr))
						continue
					}
					if _, ok := verifyPayload(got); !ok {
						corruptReads.Add(1)
					}
				}
			}
		}(w)
	}

	wg.Wait()
	elapsed := time.Since(start).Seconds()
	statP := statLat.percentiles()
	readP := readLat.percentiles()
	writeP := writeLat.percentiles()
	totalOps := statP.Count + readP.Count + writeP.Count
	var opsPerSec float64
	if elapsed > 0 {
		opsPerSec = float64(totalOps) / elapsed
	}

	return &Report{
		DurationSec:  elapsed,
		TotalOps:     totalOps,
		OpsPerSec:    opsPerSec,
		Stat:         statP,
		Read:         readP,
		Write:        writeP,
		DirSwaps:     dirSwaps.Load(),
		SwapMisses:   swapMisses.Load(),
		StaleReads:   staleReads.Load(),
		CorruptReads: corruptReads.Load(),
		Errors:       errCount.Load(),
		ErrorSamples: errSamples,
	}, nil
}
