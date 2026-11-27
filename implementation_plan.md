# Distributed FUSE Sidecar Cache for PrestaShop on GKE — Implementation Plan

## 1. Executive Summary & Confirmed Requirements

This plan specifies a high-performance, non-blocking distributed filesystem built in **Go** to replace NFS for a multi-replica **PrestaShop (PHP)** deployment on **GKE Standard**.

| Requirement | Confirmed Specification |
| :--- | :--- |
| **Platform** | GKE Standard (3–10 web app pods), `CAP_SYS_ADMIN`, `/dev/fuse`, `Bidirectional` / `HostToContainer` mount propagation |
| **Workload** | PHP / PrestaShop; ~40,000 files, ~4 GB total, heavily skewed toward very small files |
| **Mount Topology** | Single native sidecar (`initContainers` with `restartPolicy: Always`) mounting **multiple separate read-write folders** per pod (e.g., `img/`, `upload/`, `modules/`, `var/cache/`) |
| **Server Topology** | Single **Cache Server** pod backed by GCP Persistent Disk (`ReadWriteOnce`), no HA/failover |
| **Language & Transport** | **Go** (`hanwen/go-fuse/v2` + gRPC over plaintext HTTP/2 TCP inside GKE VPC; no TLS) |
| **Consistency Model** | **Strict synchronous invalidation** on every mutation (`close`/`flush`, `unlink`, `rename` file/dir, `mkdir`, `rmdir`, `truncate`, `chmod`, `utimens`) with **lease-based eviction** for unresponsive peers |
| **Failure Mode** | **Fail-fast** (`2s` RPC timeout); while disconnected, serve already-cached files from RAM (**stale-while-disconnected**) while cache misses and all writes fail fast |
| **Memory & File Limits** | Configurable per-pod content cache (default **1 GB**) with LRU eviction; **128 MB** max single-file size (returns `EFBIG`) |
| **POSIX Semantics** | Full create/read/write/delete/mkdir/rmdir/readdir, **atomic write-to-temp + rename**, **directory renames**, persisted real mode bits + `mtime`, **fixed configurable UID/GID** (e.g., `33:33`), `chown` as no-op, pod-local `flock` + last-writer-wins |

---

## 2. Evaluation of `groupcache/groupcache-go` vs. Chosen Architecture

### Why Not Use `groupcache-go` Directly?
Although `github.com/groupcache/groupcache-go` (v3) adds `Set()` and `Remove()` on top of the original immutable `golang/groupcache`, it is a poor fit as the core engine here for four concrete reasons:
1. **No Strict Synchronous Invalidation**: `groupcache-go`'s `Set()`/`Remove()` propagate to peers on a **best-effort asynchronous** basis and rely on TTL for eventual consistency. That violates the requirement that `close()` on Pod A blocks until Pods B..J have invalidated both userspace and kernel caches.
2. **Flat Byte Key-Value Model**: It has no directory hierarchy, inode/generation tracking, `readdir`, or atomic **directory rename** (renaming `var/cache/prod` would require scanning and individually deleting thousands of keys across peers).
3. **Unnecessary Peer Discovery & Mesh Complexity**: `groupcache-go` partitions keys across peers via consistent hashing and requires Kubernetes endpoint watchers (e.g., `kubegroup`) to call `SetPeers()`. Because **every write must already persist to the central Cache Server (PD)** and there are only **3–10 replicas**, the Cache Server naturally sees 100% of mutations and can push invalidations over a single persistent bidirectional gRPC stream per pod—eliminating peer discovery and split-brain failure modes entirely.
4. **Metadata Locality**: All 40,000 file metadata entries fit in **~15–25 MB of RAM** per pod. Pinning the full metadata tree locally means `stat()`/`lookup()`/`readdir()` execute in microseconds without any peer or server network hops—something a consistent-hashed peer cache cannot provide.

### Patterns Borrowed from `groupcache-go`
We will still adopt the best engineering patterns from `groupcache-go`:
- **`singleflight` Read Coalescing**: If 50 PHP-FPM workers on the same pod simultaneously miss on the same uncached product image, only **one** `GetFile` RPC is sent to the Cache Server; the other 49 waiters share the result.
- **Strict Byte-Budgeted LRU**: Explicit byte accounting (content bytes + metadata overhead) with O(1) eviction under a configurable cap (default 1 GB).
- **Immutable Content Snapshots**: Cached file bodies are treated as immutable byte buffers keyed by `(mount, path, version)` so concurrent readers never observe partial/torn overwrites.

---

## 3. System Architecture

### 3.1 High-Level Topology

```mermaid
flowchart LR
    subgraph GKE["GKE Standard Cluster (Plaintext VPC / NetworkPolicy)"]
        subgraph CS["Cache Server Pod (StatefulSet, 1 Replica)"]
            GRPC["gRPC Server + Lease & Barrier Manager"]
            META["Authoritative Metadata Index (RAM)"]
            PD[("GCP Persistent Disk (RWO, 40k files / 4GB)")]
            GRPC <--> META
            GRPC <--> PD
        end

        subgraph POD1["PrestaShop Pod 1"]
            APP1["PHP-FPM / Nginx (UID 33:33)\nHostToContainer Mounts"]
            FUSE1["Native Sidecar: fuse-client (Go FUSE3)\nBidirectional Mounts\nPinned Metadata (~20MB) + Unified 1GB LRU"]
            APP1 <-->|"POSIX syscalls (/dev/fuse)"| FUSE1
        end

        subgraph PODN["PrestaShop Pods 2..10"]
            APPN["PHP-FPM / Nginx (UID 33:33)"]
            FUSEN["Native Sidecar: fuse-client\nPinned Metadata + Unified 1GB LRU"]
            APPN <-->|"POSIX syscalls"| FUSEN
        end

        FUSE1 <-->|"1x gRPC Conn (RPCs + BiDi Watch Stream)"| GRPC
        FUSEN <-->|"1x gRPC Conn (RPCs + BiDi Watch Stream)"| GRPC
    end
```

### 3.2 Strict Synchronous Mutation & Lease-Eviction Flow

```mermaid
sequenceDiagram
    participant PHP as PHP-FPM (Pod A)
    participant C1 as FUSE Client (Pod A)
    participant S as Cache Server (PD)
    participant C2 as FUSE Client (Pod B)
    participant C3 as FUSE Client (Pod C - Hung)

    PHP->>C1: write() chunks (buffered in RAM, <=128MB)
    PHP->>C1: close() -> FUSE Flush()
    C1->>S: PutFile(mount, path, stream chunks, mode, mtime) [2s deadline]
    S->>S: Write .fusecache-tmp -> fsync -> atomic os.Rename() -> seq++
    par Broadcast InvalidationEvent(seq)
        S->>C2: InvalidationEvent(PUT, path, meta, seq)
        S->>C3: InvalidationEvent(PUT, path, meta, seq)
    end
    C2->>C2: 1. Update userspace meta & evict LRU
    C2->>C2: 2. Kernel NotifyInvalInode / NotifyEntry (lock-free worker)
    C2-->>S: InvalidationAck(seq)
    Note over S,C3: ACK timeout (e.g. 800ms) expires for Pod C
    S->>C3: Evict Lease & Close Watch Stream
    S-->>C1: PutFileResponse(meta, seq)
    C1->>C1: Update local meta + cache written bytes in LRU
    C1-->>PHP: close() returns 0 (success)
```

### 3.3 Fail-Fast & Stale-While-Disconnected State Machine

```mermaid
stateDiagram-v2
    [*] --> INIT_SYNC: Start sidecar
    INIT_SYNC --> CONNECTED: Initial metadata snapshot loaded & all mounts mounted
    INIT_SYNC --> DISCONNECTED: Initial connect failed (retry loop; /readyz=503)

    CONNECTED --> DISCONNECTED: Watch stream broken OR heartbeat/RPC >2s timeout
    DISCONNECTED --> RESYNCING: Reconnect backoff timer fires
    RESYNCING --> CONNECTED: Incremental event replay OR Full resync + kernel purge
    RESYNCING --> DISCONNECTED: Resync RPC fails

    note right of DISCONNECTED
        Cached file reads: SERVE FROM RAM (stale-while-disconnected)
        Cache misses: FAIL FAST (EIO/ETIMEDOUT)
        All writes & mutations: FAIL FAST (EIO/ETIMEDOUT)
    end note
```

---

## 4. Deep-Dive Technical Design Notes

### 4.1 Fixed UID/GID (`33:33`), Persisted Mode/`mtime`, No-op `chown` — Impact on PrestaShop
> [!IMPORTANT]
> **How this affects PrestaShop & container setup:**
> 1. **PHP-FPM and Web Server User Alignment**: PrestaShop's PHP-FPM workers typically run as `www-data` (`33:33`). Configure `fuse-client` with `--uid=33 --gid=33` and mount with `-o allow_other` (required because the sidecar runs as `root` with `CAP_SYS_ADMIN` while PHP runs as `33:33`). If Nginx runs as a separate user (e.g., `nginx` UID `101`) to serve static product images from `img/`, either run Nginx as `www-data` (`33:33`) or ensure uploaded image permissions stay world-readable (`0644` files / `0755` directories).
> 2. **Silent `chown()` / `chgrp()`**: PrestaShop's installer, module manager (`ZipArchive` extraction), and Symfony filesystem utilities occasionally invoke `chown()`/`chgrp()`. Treating `chown` as a no-op returning `0` prevents unhandled PHP `E_WARNING` exceptions while maintaining consistent `33:33` ownership across all pods.
> 3. **PHP Ownership Checks**: Calls like `is_writable()` and `fileowner($f) === posix_geteuid()` succeed cleanly because every inode reports UID/GID `33:33` alongside real persisted POSIX mode bits (`chmod` works normally).
> 4. **OPcache & `var/cache/` Coherency**: Because real `mtime` values and atomic temp+rename new inode numbers are preserved across pods, PHP OPcache (`opcache.validate_timestamps=1`) accurately detects updated compiled Smarty/Twig/Symfony PHP files.
> 5. **Concurrent `var/cache/` Rebuilds (Pod-Local `flock` + Last-Writer-Wins)**:
>    - In Linux FUSE, leaving `FUSE_FLOCK_LOCKS` disabled lets the local kernel handle `flock()` natively per pod—so PHP-FPM workers *within the same pod* serialize safely without any network overhead.
>    - Across pods, single-file writes are safe because PrestaShop/Symfony uses atomic `write-to-temp + rename` (and the server also writes atomically via temp+rename).
>    - If two pods simultaneously trigger a full Symfony cache rebuild (`var/cache/prod`), both pods will compile templates in parallel and last-writer-wins on each atomic rename. This will not corrupt files, though it may momentarily duplicate CPU work on cold rebuilds. (Keep PHP sessions and PrestaShop object cache in Redis rather than filesystem.)

### 4.2 Avoiding Kernel FUSE Stale Reads & Notification Deadlocks
Even when userspace memory is invalidated, the Linux kernel caches dentries, attributes, and file data pages unless explicitly purged:
- **Strategy**: Use `hanwen/go-fuse/v2/fs` with `FOPEN_KEEP_CACHE` on read-only opens + explicit reverse kernel notifications (`NotifyDelete`, `NotifyEntry`, `NotifyContent`) triggered upon receiving an `InvalidationEvent`, **prior to sending `InvalidationAck`**.
- **Critical Deadlock Avoidance**: Calling `Notify*` synchronously while holding a metadata mutex inside a FUSE daemon can deadlock if the Linux kernel simultaneously issues a `Lookup`/`Getattr` waiting on that same mutex. Therefore, the invalidation handler **must** update userspace state under lock, **release all locks**, execute the kernel `Notify*` calls on a dedicated invalidation worker goroutine, wait for `Notify*` to return, and *only then* send `InvalidationAck`.
- **Diagnostic Escape Hatch**: Provide a `--direct-io` CLI flag (`FOPEN_DIRECT_IO` + zero entry/attr timeouts) so operators can bypass the kernel page cache entirely for troubleshooting or A/B benchmarking.

### 4.3 `Flush()` vs. `Release()` & Dirty Write Accounting
- In Linux FUSE, `close(2)` calls **`Flush()`** and propagates its return code back to PHP (`fclose`/`file_put_contents`), whereas **`Release()`** runs asynchronously when the last kernel reference drops and cannot return errors to user space.
- Therefore, dirty file uploads + strict synchronous invalidation **must** execute in `Flush()` (and `Fsync()`). `Release()` only cleans up buffer memory (or flushes if dirty due to an abnormal close).
- **128 MB Limit Enforcement**: Enforced in `Write()` before allocating beyond `128 MB` (`offset + len(data) > maxFileSize` returns `syscall.EFBIG` immediately), and re-enforced defensively on the Cache Server. Active dirty buffers are also tracked against a configurable total dirty-memory ceiling to prevent OOMKills under concurrent uploads.

### 4.4 Multi-Mount Unified Architecture
A single `fuse-client` process mounts all configured folders (e.g., `img`, `upload`, `modules`, `var-cache`) simultaneously:
- **1 shared gRPC connection & 1 bidirectional Watch stream** per pod (instead of N streams).
- **1 unified configurable LRU memory pool** (default 1 GB) shared across all mounts, preventing artificial fragmentation.
- **K8s Shared Volume Trick**: Mount a single `emptyDir` at `/mnt/fuse-shared` in both containers (`Bidirectional` on sidecar, `HostToContainer` on PrestaShop). The sidecar mounts each configured folder inside `/mnt/fuse-shared/<name>` (e.g., `/mnt/fuse-shared/img`, `/mnt/fuse-shared/var-cache`), and PrestaShop mounts those subdirectories into `/var/www/html/img`, `/var/www/html/var/cache`, etc. via `volumeMounts[].subPath` (or direct paths/symlinks).

---

## 5. Recommended Repository Layout

```text
fuse-cache/
├── cmd/
│   ├── cache-server/main.go         # Server entrypoint, flags/YAML config, graceful shutdown
│   └── fuse-client/main.go          # Multi-mount FUSE3 sidecar entrypoint + /healthz /readyz /metrics
├── api/proto/v1/
│   └── cache.proto                  # gRPC service, streaming Put/Get, Watch, InvalidationEvent/Ack
├── internal/
│   ├── config/                      # Typed config parsing & strict validation
│   ├── server/
│   │   ├── storage.go               # PD export manager, safe path containment, atomic temp+rename
│   │   ├── metaindex.go             # Authoritative in-memory tree, seq counter, subtree rename
│   │   ├── leases.go                # Active client registry, heartbeats, ring buffer, ACK barrier & eviction
│   │   └── grpc_service.go          # gRPC handlers tying storage + barrier together
│   ├── client/
│   │   ├── lru.go                   # Byte-budgeted LRU + singleflight coalescing
│   │   ├── metamirror.go            # Pinned multi-mount local metadata tree
│   │   ├── transport.go             # Fail-fast (2s) gRPC client, Watch loop, reconnect/resync state machine
│   │   └── fusefs/                  # hanwen/go-fuse/v2 nodes, file handles, lock-free kernel invalidator
│   └── metrics/                     # Prometheus collectors
├── test/
│   ├── integration/                 # Multi-client gRPC & chaos tests (in-process)
│   └── fuse_e2e/                    # Real Linux FUSE mount tests (run in privileged Docker/CI)
├── deploy/
│   ├── docker/                      # Dockerfile.server & Dockerfile.client (with fuse3)
│   └── k8s/                         # Cache Server StatefulSet, PrestaShop native sidecar patch, NetworkPolicy
└── Makefile                         # proto, build, test-unit, test-race, test-fuse-docker, lint
```

---

## 6. Detailed Phased Implementation Plan & Validation Tests

Each phase is self-contained and **must pass its validation test suite** before moving to the next phase.

---

### Phase 0: Project Scaffolding, Configuration & Protobuf Contract
**Goal**: Establish the Go module, configuration validation, Prometheus scaffolding, and the versioned gRPC/Protobuf wire protocol.

**Deliverables**:
1. Initialize Go module (`go 1.24+`), `Makefile`, linter config (`golangci-lint`), and directory structure.
2. Author `api/proto/v1/cache.proto` defining:
   - `GetSnapshot(mounts)` → streamed metadata snapshot + `server_instance_id` + `current_seq`
   - `Watch(stream WatchClientMsg) returns (stream WatchServerMsg)` → client sends `Register`, `Heartbeat`, `InvalidationAck(seq)`; server sends `Registered(session_id, server_instance_id, seq)`, `InvalidationEvent`, `FullResyncRequired`, `HeartbeatAck`
   - `GetFile(mount, path)` → server-streamed 1 MB chunks + metadata header
   - `PutFile(stream PutFileChunk)` → client-streamed 1 MB chunks + metadata + `exclusive` flag → returns `MetaEntry` + `seq`
   - `CreateFile`, `Unlink`, `Mkdir`, `Rmdir`, `Rename` (file or directory), `Truncate`, `SetAttr` (mode, mtime), `Symlink`
3. Implement `internal/config` supporting YAML + env overrides:
   - Server: `--data-dir`, export allowlist, `--max-file-size=128MB`, `--invalidation-ack-timeout=800ms`, `--ring-buffer-size=10000`, `--fsync-writes=true`
   - Client: `--server-addr`, `--mounts=img:/mnt/fuse/img,upload:/mnt/fuse/upload,...`, `--cache-size=1GB`, `--max-file-size=128MB`, `--rpc-timeout=2s`, `--uid=33`, `--gid=33`, `--direct-io=false`

**Phase 0 Validation Tests**:
- [ ] `TestConfigValidation`: Rejects overlapping mount paths, path traversal export names (`../`), zero/negative timeouts, `max_file_size > cache_size`, invalid UID/GID.
- [ ] `TestProtoRoundTrip`: Marshals/unmarshals every RPC message and `InvalidationEvent` variant (PUT, UNLINK, RENAME_FILE, RENAME_DIR, MKDIR, RMDIR, SETATTR, TRUNCATE).
- [ ] `go test -race ./...` and `go vet ./...` pass cleanly.

---

### Phase 1: Cache Server Core — Storage Engine & Authoritative Metadata Index
**Goal**: Build the PD-backed storage engine and in-memory metadata tree capable of indexing 40,000+ small files in milliseconds and executing every mutation atomically.

**Deliverables**:
1. **Export & Path Safety (`storage.go`)**:
   - Strict containment per export directory (using Go `os.Root` or `filepath.Clean` + symlink-safe prefix checks) blocking any `..` traversal.
   - Startup cleanup removing orphaned `.fusecache-tmp-*` files from prior crashes.
   - Startup parallel directory walker populating the in-memory metadata index.
2. **Atomic Disk Operations (`storage.go`)**:
   - `PutFile`: Stream chunks into `<export>/.fusecache-tmp-<uuid>`, abort & delete temp file immediately if cumulative bytes exceed `128 MB`, apply `chmod` & `Chtimes`, `fsync` file + parent dir, atomically `os.Rename` into place.
   - `CreateFile`: Supports `O_CREAT | O_EXCL` cleanly (`EEXIST` on collision).
   - `Rename`: Supports both file overwrite renames (atomic POSIX replace) and **directory renames** (including renaming over an empty target directory if POSIX allows, returning `ENOTEMPTY` otherwise).
   - `Unlink`, `Mkdir`, `Rmdir`, `Truncate`, `SetAttr` (mode + mtime), `Symlink`, `GetFile` (streamed).
3. **Authoritative Metadata Index (`metaindex.go`)**:
   - Per-mount tree indexed by path + parent-child map for O(1) `lookup`/`readdir` and atomic subtree path re-prefixing on directory rename.
   - Stores `{ino, size, mode, mtime_ns, is_dir, symlink_target, version}`.
   - Monotonic `seq uint64` incremented under write lock on every committed mutation.

**Phase 1 Validation Tests**:
- [ ] `TestStorageCRUD`: End-to-end tests against `t.TempDir()` covering create, read, overwrite, truncate, unlink, mkdir, rmdir, chmod, utimens, symlink.
- [ ] `TestAtomicOverwriteAndOExcl`: Verify `PutFile` leaves no `.fusecache-tmp-*` files on success or mid-stream error; verify `CreateFile(excl=true)` fails with `AlreadyExists` when target exists.
- [ ] `TestDirectoryRenameSubtree`: Create nested tree `var/cache/prod/twig/a/b.php`, rename `var/cache/prod` → `var/cache/prod_old`, verify both disk and in-memory metadata index reflect new paths, old paths return `ENOENT`, and child inodes/metadata remain intact.
- [ ] `TestMaxFileSizeEnforcement`: 128 MB file succeeds; `128 MB + 1 byte` fails with `ResourceExhausted` / `EFBIG` and cleans up temp file.
- [ ] `TestPathTraversalBlocked`: Attempts like `../secret`, `img/../../etc/passwd` return `PermissionDenied`.
- [ ] `TestConcurrencyRace`: `go test -race` with 50 concurrent goroutines performing mixed reads, atomic writes, and renames.
- [ ] `BenchmarkStartupScan40kFiles`: Generate 40,000 small files across nested directories; verify cold startup scan completes in `< 1s` on SSD and metadata RAM footprint stays `< 40 MB`.

---

### Phase 2: Lease Manager, Watch Stream & Strict Synchronous Invalidation Barrier
**Goal**: Implement the Cache Server's gRPC layer, client lease lifecycle, bounded event ring buffer, and strict synchronous invalidation barrier with automatic eviction of unresponsive peers.

**Deliverables**:
1. **Lease & Session Registry (`leases.go`)**:
   - Assigns unique `session_id` per connected client; exposes server boot `server_instance_id` (UUID).
   - Tracks `last_acked_seq` and `last_heartbeat_at` per client.
   - Background reaper evicts clients missing heartbeats (e.g., >5s).
2. **Event Ring Buffer**:
   - Retains the last `N` (default 10,000) `InvalidationEvent`s in memory so briefly disconnected clients can catch up incrementally without wiping their 1 GB content cache.
3. **Strict Synchronous Invalidation Barrier**:
   - Every mutating RPC (`PutFile`, `CreateFile`, `Unlink`, `Rename`, `Mkdir`, `Rmdir`, `Truncate`, `SetAttr`, `Symlink`) commits to disk/index, appends to the ring buffer, and invokes `Barrier(ctx, originSessionID, event)`.
   - `Barrier` fans out `event` concurrently to all active peer sessions (excluding `originSessionID`) and waits on per-session ACK channels up to `invalidation_ack_timeout` (default `800ms`).
   - Any peer failing to ACK before the deadline is **immediately evicted** (removed from active map + Watch stream cancelled) so the mutating RPC unblocks and returns success.
4. **Reconnect / Resync Protocol**:
   - On `Watch` registration with `(prev_instance_id, last_seq)`:
     - If `prev_instance_id == current` and `last_seq` is still inside the ring buffer → replay events `(last_seq+1 .. current_seq)` before entering live mode.
     - Otherwise → send `FullResyncRequired` so the client re-snapshots metadata and purges stale entries.

**Phase 2 Validation Tests**:
- [ ] `TestStrictSyncBarrierAllPeers`: Spin up 1 server + 10 mock clients; delay Peer #7's ACK by `150ms`; assert Client #1's `PutFile` / `Rename` / `Unlink` / `Mkdir` / `Truncate` / `SetAttr` blocks for `>= 150ms` and only returns after Peer #7 ACKs.
- [ ] `TestHungPeerLeaseEviction`: Freeze Peer #4 (never ACKs); execute mutation on Client #1 with `ack_timeout=300ms`; assert Client #1 succeeds in `~300–400ms`, Peer #4's Watch stream is closed by server, and subsequent mutations complete in `< 5ms` without waiting on Peer #4.
- [ ] `TestIncrementalReplayOnBriefDisconnect`: Disconnect Peer #2, perform 20 mutations from Peer #1, reconnect Peer #2 with `last_seq`; assert server replays exact 20 events in strict `seq` order without `FullResyncRequired`.
- [ ] `TestFullResyncOnServerRestartOrOverflow`: Restart server (new `server_instance_id`) and also test > ring-buffer mutations; verify reconnecting client receives `FullResyncRequired`.
- [ ] `TestBarrierChurnRace`: `go test -race` while 20 clients rapidly connect, disconnect, and mutate concurrently.

---

### Phase 3: Client Core — Unified LRU Cache, Metadata Mirror & Fail-Fast Transport
**Goal**: Build the client-side data plane independent of kernel FUSE so every caching, concurrency, and failure-mode invariant is exhaustively unit-tested.

**Deliverables**:
1. **Byte-Budgeted LRU Content Cache (`lru.go`)**:
   - Configurable max bytes (default `1 GB`), sharded or mutex-guarded doubly-linked list + hash map keyed by `(mount, path)`.
   - Stores `{version, data []byte, size}` with exact byte accounting; evicts least-recently-used entries when inserting new content.
   - Integrates `golang.org/x/sync/singleflight` keyed by `(mount, path)` so concurrent cache misses coalesce into a single server `GetFile` RPC.
   - Supports prefix/subtree eviction (`EvictPrefix(mount, dirPath)`) for directory renames.
2. **Pinned Multi-Mount Metadata Mirror (`metamirror.go`)**:
   - Mirrors all configured mounts in RAM (~15–25 MB for 40k files).
   - Applies live `InvalidationEvent`s (including atomic subtree rename) and full resync diffs (comparing `(ino, size, mtime_ns, version)` so unchanged cached file contents can even be retained safely, or strictly evicted on mismatch).
3. **Fail-Fast Transport & Connection State Machine (`transport.go`)**:
   - Single gRPC channel with keepalive + strict `2s` per-RPC timeout (`context.WithTimeout`).
   - State machine: `INIT_SYNC` → `CONNECTED` ↔ `DISCONNECTED` → `RESYNCING`.
   - When `DISCONNECTED`:
     - **Cached read** (`Get` hit in LRU + metadata present) → returns immediately from RAM (**stale-while-disconnected**).
     - **Cache miss** or **any write/mutation** → fails immediately (`ErrDisconnected` → `EIO`/`ETIMEDOUT`) without hanging.
   - Background reconnect loop with exponential backoff (`200ms` → `5s` with jitter).
   - Emits invalidation callbacks to a pluggable `KernelInvalidator` interface (mocked in Phase 3, wired to `go-fuse` in Phase 4) **before** sending `InvalidationAck`.

**Phase 3 Validation Tests**:
- [ ] `TestLRUBudgetAndEviction`: Configure `1 MB` cap, insert 15 × `100 KB` files, assert total bytes `<= 1 MB`, oldest 5 evicted, re-accessed hot files retained.
- [ ] `TestSingleflightMissCoalescing`: Launch 50 goroutines requesting the same uncached file simultaneously; assert Cache Server receives **exactly 1** `GetFile` RPC and all 50 callers receive identical bytes.
- [ ] `TestClientEnforces128MBBeforeRPC`: Attempt write `> 128 MB`; assert immediate `EFBIG` with `0` RPCs sent to server.
- [ ] `TestFailFastAndStaleWhileDisconnected`:
  1. Warm cache with `a.jpg` (cached); leave `b.jpg` uncached on server.
  2. Stop Cache Server.
  3. Assert reading `a.jpg` succeeds in `< 1ms` (stale-while-disconnected).
  4. Assert reading `b.jpg` fails within `<= 2s` (and `< 10ms` once state transitions to `DISCONNECTED`).
  5. Assert writing `c.jpg` / deleting `a.jpg` fails fast within `<= 2s`.
  6. Restart Cache Server with modified `a.jpg` on PD; wait for reconnect/resync; assert reading `a.jpg` now returns the **new** content.
- [ ] `TestKernelInvalidatorOrderedBeforeAck`: Using a mock `KernelInvalidator`, verify `Invalidate()` completes *before* `InvalidationAck(seq)` is transmitted on the wire.

---

### Phase 4: Multi-Mount FUSE3 Daemon & Kernel Cache Coherency
**Goal**: Implement the Linux FUSE3 filesystem layer using `hanwen/go-fuse/v2`, supporting multiple simultaneous mounts, PrestaShop POSIX semantics, deadlock-free kernel invalidation, health endpoints, and Prometheus metrics.

**Deliverables**:
1. **FUSE3 Node & Handle Implementation (`internal/fusefs/`)**:
   - Mounts all configured paths concurrently in one Go process (`AllowOther: true`, configurable `UID`/`GID` default `33:33`, `EntryTimeout=60s`, `AttrTimeout=60s`, optional `--direct-io` flag).
   - Implements `NodeLookuper`, `NodeGetattrer`, `NodeReaddirer`, `NodeOpener`, `NodeCreater`, `NodeUnlinker`, `NodeMkdirer`, `NodeRmdirer`, `NodeRenamer`, `NodeSetattrer`, `NodeSymlinker`, `NodeReadlinker`, `NodeStatfser`.
   - File handles:
     - Read-only handles serve from LRU (`FOPEN_KEEP_CACHE`) with `singleflight` miss fill.
     - Writable handles buffer in RAM (pre-loading existing content if opened without `O_TRUNC`), enforce `128 MB` cap in `Write()`, and commit atomically + trigger strict barrier in **`Flush()`** and **`Fsync()`**.
   - `Setattr`: persists `mode` (`chmod`) and `mtime` (`utimens`) and `size` (`truncate`) to server; treats `uid`/`gid` (`chown`) as a no-op returning `OK`.
   - Leave kernel `flock` local (do not enable distributed `FUSE_FLOCK_LOCKS`).
2. **Deadlock-Free Kernel Invalidator**:
   - Dedicated invalidator goroutine per mount executes `NotifyEntry` / `NotifyDelete` / `NotifyContent` **without holding any metadata or FUSE mutex**, then signals the transport layer to send `InvalidationAck`.
   - On directory rename: invalidates old parent entry, new parent entry, and cached child inodes under the renamed subtree.
3. **Observability & Lifecycle (`cmd/fuse-client/main.go`)**:
   - HTTP server on localhost/configurable port:
     - `/healthz`: process alive + FUSE loops healthy
     - `/readyz`: `200 OK` only when initial sync completed and **all** configured FUSE mounts are active
     - `/metrics`: Prometheus metrics (cache hit/miss ratio, LRU bytes used, evictions, dirty buffers, RPC latency histogram, invalidation ACK latency, lease evictions, connection state gauge)
   - Graceful `SIGTERM`/`SIGINT` handler: flushes open dirty handles, calls `server.Unmount()` on all mounts cleanly (with `fusermount3 -uz` fallback on timeout).

**Phase 4 Validation Tests** *(executed on Linux / privileged Docker container with `/dev/fuse`)*:
- [ ] `TestFusePosixCompliance`: Mount 2 folders (`img`, `var-cache`) via real FUSE; validate using real OS syscalls (`os.Create`, `os.WriteFile`, `os.ReadFile`, `os.Rename`, `os.Remove`, `os.MkdirAll`, `os.Chmod`, `os.Chtimes`, `os.Chown` no-op, `syscall.Flock`, `os.Truncate`, `os.Symlink`/`os.Readlink`, `os.ReadDir`).
- [ ] `TestFusePrestaShopPatterns`:
  - Atomic `write-to-temp + rename` while another fd holds the previous version open (assert old fd reads old bytes, new `os.Open` reads new bytes).
  - Directory rename `mv var-cache/prod var-cache/prod_old` with 200 nested PHP files; assert `os.ReadDir` and `os.Stat` reflect the rename immediately.
  - Assert `stat()` latency on 10,000 cached files averages `< 100µs`.
- [ ] `TestFuseMultiClientStrictCoherency`: Mount **3 independent `fuse-client` processes** against 1 `cache-server`:
  - Client 2 pre-reads `product-1.jpg` (warms both userspace LRU **and** Linux kernel page cache!).
  - Client 1 overwrites `product-1.jpg` and closes it.
  - **Immediately (`0ms` sleep)** Client 2 calls `os.ReadFile("product-1.jpg")` → assert it sees the exact new bytes (proving kernel page cache was purged before Client 1's `close()` returned!).
  - Repeat for `unlink`, file `rename`, and **directory `rename`**.
- [ ] `TestFuse128MBLimit`: Write `128 MB + 1 byte` via standard `os.File.Write`; assert `syscall.EFBIG` is returned and no corrupt file exists on server.
- [ ] `TestFuseServerKillNonBlocking`: Kill `cache-server` with `SIGKILL` while mounted; assert:
  - Reading cached file via `os.ReadFile` succeeds immediately.
  - Reading uncached file returns error within `<= 2s` (process does NOT enter uninterruptible `D` state!).
  - Writing a file returns error within `<= 2s`.
  - Restart `cache-server` → within reconnect window, writes succeed again and coherency resumes.

---

### Phase 5: Containerization, Native Sidecar Lifecycle & GKE Deployment Manifests
**Goal**: Package both binaries cleanly and build production-ready GKE Standard Kubernetes manifests using native sidecars (`initContainers` with `restartPolicy: Always`).

**Deliverables**:
1. **Dockerfiles (`deploy/docker/`)**:
   - `Dockerfile.server`: Multi-stage `golang:1.24` → `distroless/static` or minimal Alpine static binary.
   - `Dockerfile.client`: Multi-stage `golang:1.24` → minimal Debian/Alpine image installing `fuse3` (`fusermount3`) and setting `user_allow_other` in `/etc/fuse.conf`.
2. **Kubernetes Manifests (`deploy/k8s/`)**:
   - **Cache Server (`StatefulSet`, 1 replica)**:
     - GCP PD PVC (`standard-rwo` or `premium-rwo` SSD, `ReadWriteOnce`).
     - Headless/ClusterIP `Service` on gRPC port (e.g., `50051`).
     - Liveness/readiness probes + Prometheus scrape annotations.
   - **PrestaShop Deployment with Native Sidecar**:
     - Shared `emptyDir` volume (`fuse-mounts`) mounted at `/mnt/fuse`:
       - Native sidecar (`initContainers` with `restartPolicy: Always`): `mountPropagation: Bidirectional`, `securityContext.capabilities.add: ["SYS_ADMIN"]`, `/dev/fuse` `hostPath` device mount, `GOMEMLIMIT` set to ~85% of container memory limit (e.g., `1.3Gi` limit for `1Gi` LRU cache + Go/metadata headroom).
       - Sidecar `startupProbe` hitting `http://127.0.0.1:8080/readyz` — guarantees Kubernetes **waits until all FUSE mounts are live and synced** before starting the PrestaShop PHP-FPM / Nginx containers.
       - PrestaShop container(s): `mountPropagation: HostToContainer` mounting `/mnt/fuse/img` → `/var/www/html/img`, `/mnt/fuse/upload` → `/var/www/html/upload`, `/mnt/fuse/modules` → `/var/www/html/modules`, `/mnt/fuse/var-cache` → `/var/www/html/var/cache` (via `subPath` or direct mounts/symlinks).
     - **Graceful Termination**: Because Kubernetes terminates native sidecars *after* main containers exit, PrestaShop drains active HTTP requests first, then `fuse-client` unmounts cleanly without `Transport endpoint is not connected` errors.
   - **`NetworkPolicy`**: Restricts `cache-server:50051` ingress exclusively to pods carrying the PrestaShop app label (compensating for plaintext/no-TLS transport).

**Phase 5 Validation Tests**:
- [ ] `TestContainerMountPropagation`: Run a Docker Compose or `kind` multi-container test replicating `Bidirectional` (sidecar) → `HostToContainer` (app container running as UID `33:33` `www-data`).
- [ ] `TestStartupOrdering`: Delay `cache-server` startup by 5s; assert native sidecar `/readyz` stays `503` until mounted, and app container starts only *after* all 4 mount paths are readable/writable.
- [ ] `TestGracefulPodShutdown`: Send `SIGTERM` to pod under active reads/writes; verify zero I/O errors during drain and clean FUSE unmount (`mount | grep fuse` empty on exit).
- [ ] `TestNetworkPolicyDryRun`: Validate manifests with `kubectl apply --dry-run=server` (or `kubeconform`) and confirm unauthorized test pod cannot connect to `cache-server:50051`.

---

### Phase 6: PrestaShop Staging E2E, Performance & Chaos Validation
**Goal**: Validate the complete system under realistic PrestaShop workloads (40k files / 4 GB / 3–10 pods) on GKE Standard before production cutover.

**Deliverables**:
1. Load generator / benchmark script simulating PrestaShop I/O mix (98% small-file reads + heavy `stat()` storms, 2% atomic writes/renames + periodic Symfony cache directory swap).
2. Google Cloud Monitoring dashboard JSON & PromQL alert policy JSONs (`gcloud monitoring dashboards create` / `gcloud alpha monitoring policies create`, scraped via GKE Managed Service for Prometheus `PodMonitoring`: cache hit ratio `< 85%`, invalidation barrier p99 `> 200ms`, lease evictions `> 0`, sidecar disconnected, sidecar memory utilization `> 85%` limit).
3. Cutover runbook: migrating existing PD/NFS data to Cache Server PVC, verifying permissions (`33:33`), rolling out PrestaShop pods, and rollback steps.

**Phase 6 Validation Tests (Staging GKE Cluster)**:
- [ ] `E2E-1 Product Image Upload Consistency`: Upload a new product image via PrestaShop back-office (hits Pod A) → immediately send 50 requests hitting Pods B..J → assert `100%` HTTP 200 with exact image bytes.
- [ ] `E2E-2 Symfony / Smarty Cache Clear`: Trigger PrestaShop `Clear Cache` (deletes/renames `var/cache/prod`) while `k6`/`wrk` sustains 200 RPS across 5 pods → assert zero stuck mounts, zero corrupted PHP includes, and rapid convergence across all pods.
- [ ] `E2E-3 Module Install / Update`: Upload & enable a PrestaShop module via back-office on Pod A → verify Pods B..J immediately detect the module files and render pages cleanly.
- [ ] `Chaos-1 Cache Server Pod Restart`: Run `kubectl delete pod cache-server-0` under active traffic:
  - Assert zero PHP-FPM workers hang (no D-state processes, no NFS-style pod lockups).
  - Assert cached pages/images continue returning HTTP 200 (stale-while-disconnected).
  - Assert write endpoints fail fast (`<= 2s`).
  - Assert full automatic recovery within `< 5s` of `cache-server-0` becoming `Ready`.
- [ ] `Chaos-2 Frozen Sidecar Peer`: Pause 1 of 5 sidecars (`SIGSTOP` / network partition) while other 4 pods write → assert other 4 pods experience at most a single `~800ms` latency bump (lease eviction) and stay healthy; resume paused pod → assert full resync with zero stale reads.
- [ ] `Soak-1 24h Memory Stability`: Continuously access the full 4 GB / 40k file dataset across pods with `1 GB` LRU limit → assert sidecar RSS remains flat (no leaks, zero OOMKills, stable LRU eviction rate).

---

## 7. Key Configuration Defaults Summary

| Parameter | Component | Default Value | Notes |
| :--- | :--- | :--- | :--- |
| `max_file_size` | Server & Client | `128 MiB` | Returns `EFBIG` immediately if exceeded |
| `cache_size` | Client | `1 GiB` | Unified LRU across all mounts; configurable upward |
| `rpc_timeout` | Client | `2s` | Strict fail-fast deadline on all RPCs |
| `invalidation_ack_timeout` | Server | `800ms` | Evicts unresponsive peer lease before client `2s` timeout |
| `heartbeat_interval` / `lease_ttl` | Client / Server | `1s` / `5s` | Detects dead peers proactively |
| `event_ring_buffer` | Server | `10,000` events | Enables fast incremental catch-up after brief blips |
| `uid` / `gid` | Client | `33` / `33` | Matches PrestaShop `www-data`; `chown` is no-op |
| `entry_timeout` / `attr_timeout` | Client (FUSE) | `60s` | Safe because reverse kernel invalidation purges entries before ACK |
| Sidecar Memory Request / Limit | K8s Pod | `1.2Gi` / `1.5Gi` | `1 GiB` LRU + ~25 MB metadata + Go runtime (`GOMEMLIMIT=1300MiB`) |
