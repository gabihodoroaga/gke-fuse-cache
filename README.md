# gke-fuse-cache

High-performance, non-blocking distributed FUSE3 sidecar cache in **Go** (`hanwen/go-fuse/v2` + gRPC) designed to replace NFS for multi-replica **PrestaShop (PHP)** deployments on **GKE Standard**.

## Architecture

- **Cache Server (`cmd/cache-server`)**: Single-replica `StatefulSet` backed by a `ReadWriteOnce` GCP Persistent Disk. Maintains an authoritative in-memory metadata index (`~9.5 MiB` for 40,000 files, `~90 ms` cold startup scan), executes atomic `.fusecache-tmp-*` + `fsync` + `rename` writes, and coordinates **strict synchronous peer invalidation** with lease eviction (`800ms` ACK timeout, `5s` heartbeat TTL).
- **FUSE3 Native Sidecar (`cmd/fuse-client`)**: Runs as a Kubernetes native sidecar (`initContainers` with `restartPolicy: Always`), mounting multiple read-write folders (`img/`, `upload/`, `modules/`, `var-cache/`) simultaneously using:
  - **Pinned in-memory metadata** (`stat()`/`readdir()` served locally in microseconds).
  - **Unified configurable LRU content cache** (default `1 GiB`) with `singleflight` miss coalescing.
  - **Strict synchronous kernel invalidation** (`NotifyContent` / `NotifyEntry` / `NotifyDelete` on dedicated lock-free workers before sending `InvalidationAck`).
  - **Fail-fast (`2s` RPC timeout) + stale-while-disconnected**: cached reads keep serving from RAM while cache misses and writes fail fast instead of hanging in `D` state.
  - **PrestaShop semantics**: fixed configurable `UID`/`GID` (`33:33` `www-data`), no-op `chown`, persisted `chmod`/`mtime`, `128 MiB` max file size (`EFBIG`), and pod-local `flock`.
- **GCP Observability**: Exposes `/metrics` scraped by **Google Cloud Managed Service for Prometheus (GMP)** via `PodMonitoring` CRDs, paired with a **Cloud Monitoring Dashboard** and **5 PromQL Alert Policies**.

## Repository Layout

```text
├── api/proto/v1/          # gRPC & Protobuf contract (CacheService)
├── cmd/
│   ├── cache-server/      # PD-backed cache server binary
│   ├── fuse-client/       # Multi-mount FUSE3 native sidecar binary
│   └── loadgen/           # PrestaShop 98/2 read/write + dir-swap load generator
├── internal/
│   ├── config/            # YAML + FUSECACHE_* env config & validation
│   ├── metrics/           # Prometheus collectors
│   ├── server/            # Storage engine, MetaIndex, LeaseManager, gRPC service
│   ├── client/            # Unified LRU + singleflight, MetaMirror, fail-fast transport
│   │   └── fusefs/        # go-fuse/v2 nodes, handles, lock-free kernel invalidator, HTTP probes
│   └── loadgen/           # Load generator & cross-mount coherency verifier
├── deploy/
│   ├── cloudbuild/        # Cloud Build trigger creation script & validation tests
│   ├── docker/            # Multi-stage Dockerfiles (server & client with fuse3)
│   ├── k8s/               # GKE manifests (StatefulSet, native sidecar Deployment, NetworkPolicy, GMP PodMonitoring)
│   └── observability/     # Cloud Monitoring dashboard JSON, PromQL alert JSONs, deploy script
├── cloudbuild.yaml        # Cloud Build pipeline for gke-fuse-cache-server and gke-fuse-cache-client
├── test/
│   ├── fuse_e2e/          # Real Linux kernel FUSE3 E2E tests
│   ├── container_e2e/     # Multi-container mount propagation & lifecycle E2E tests
│   └── chaos_e2e/         # PrestaShop load + server kill + docker pause/unpause + LRU soak tests
└── docs/
    └── cutover-runbook.md # GKE & Cloud Monitoring cutover and rollback guide
```

## Build & Test Commands

```sh
# Generate protobufs
make proto

# Build all binaries (cache-server, fuse-client, loadgen)
make build

# Run unit & integration tests with race detector
make test-race

# Run real Linux kernel FUSE3 E2E tests in privileged Docker
make test-fuse-docker

# Run multi-container Docker mount propagation & lifecycle tests
make test-container-e2e

# Run Phase 6 PrestaShop load + Chaos-1/2 + LRU memory soak tests in Docker
make test-chaos-docker

# Create Cloud Build trigger for main branch (eu.gcr.io/aparaturafiscala-178410/gke-fuse-cache-{server,client})
./deploy/cloudbuild/create-trigger.sh --project aparaturafiscala-178410
```

See [docs/cutover-runbook.md](docs/cutover-runbook.md) for full GKE deployment and Cloud Monitoring setup instructions.
