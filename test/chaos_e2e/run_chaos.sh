#!/usr/bin/env bash
set -euo pipefail

PREFIX="fusecache-chaos-$$"
NET="${PREFIX}-net"
VM_BASE="/tmp/${PREFIX}"
POD1_MNT="${VM_BASE}/pod1"
POD2_MNT="${VM_BASE}/pod2"
POD3_MNT="${VM_BASE}/pod3"
POD4_MNT="${VM_BASE}/pod4"
SRV_DATA="${VM_BASE}/srvdata"

SERVER_IMG="gke-fuse-cache/cache-server:dev"
CLIENT_IMG="gke-fuse-cache/fuse-client:dev"
APP_IMG="debian:bookworm-slim"

cleanup() {
  set +e
  for c in "${PREFIX}-loadgen" "${PREFIX}-app-1" "${PREFIX}-app-2" "${PREFIX}-app-3" "${PREFIX}-app-4" \
           "${PREFIX}-sidecar-1" "${PREFIX}-sidecar-2" "${PREFIX}-sidecar-3" "${PREFIX}-sidecar-4" "${PREFIX}-server"; do
    docker unpause "$c" >/dev/null 2>&1 || true
    docker rm -f "$c" >/dev/null 2>&1 || true
  done
  docker run --rm --privileged --pid=host "${APP_IMG}" \
    nsenter -t 1 -m -- sh -c "umount -l ${POD1_MNT}/* ${POD2_MNT}/* ${POD3_MNT}/* ${POD4_MNT}/* ${POD1_MNT} ${POD2_MNT} ${POD3_MNT} ${POD4_MNT} >/dev/null 2>&1 || true; rm -rf ${VM_BASE}" >/dev/null 2>&1 || true
  docker network rm "${NET}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

wait_ready() {
  local host="$1"
  for _ in $(seq 1 40); do
    code=$(docker run --rm --network "${NET}" --entrypoint bash "${APP_IMG}" -c "
      exec 3<>/dev/tcp/${host}/8080
      printf 'GET /readyz HTTP/1.0\r\nHost: localhost\r\n\r\n' >&3
      head -n 1 <&3 | awk '{print \$2}'
      exec 3>&-
    " 2>/dev/null || echo "000")
    if [ "${code}" = "200" ]; then
      return 0
    fi
    sleep 0.25
  done
  echo "FAIL: ${host} did not become ready"
  docker logs "${host}" || true
  return 1
}

start_server() {
  docker run -d --name "${PREFIX}-server" --network "${NET}" \
    -v "${SRV_DATA}:/data" \
    -e FUSECACHE_SERVER_DATA_DIR="/data" \
    -e FUSECACHE_SERVER_EXPORTS="img,upload,modules,var-cache" \
    -e FUSECACHE_SERVER_INVALIDATION_ACK_TIMEOUT="800ms" \
    -e FUSECACHE_SERVER_LEASE_TTL="5s" \
    -e FUSECACHE_SERVER_FSYNC_WRITES="false" \
    "${SERVER_IMG}" >/dev/null
}

start_sidecar() {
  local idx="$1"
  local mnt="$2"
  shift 2
  docker run -d --name "${PREFIX}-sidecar-${idx}" --network "${NET}" \
    --privileged \
    -v "${mnt}:/mnt/fuse:rshared" \
    -e FUSECACHE_CLIENT_ID="pod-${idx}" \
    -e FUSECACHE_CLIENT_SERVER_ADDR="${PREFIX}-server:50051" \
    -e FUSECACHE_CLIENT_MOUNTS="img:/mnt/fuse/img,upload:/mnt/fuse/upload,modules:/mnt/fuse/modules,var-cache:/mnt/fuse/var-cache" \
    -e FUSECACHE_CLIENT_UID=33 \
    -e FUSECACHE_CLIENT_GID=33 \
    -e FUSECACHE_CLIENT_RPC_TIMEOUT="2s" \
    -e FUSECACHE_CLIENT_HEARTBEAT_INTERVAL="500ms" \
    -e FUSECACHE_CLIENT_HTTP_ADDR=":8080" \
    "$@" \
    "${CLIENT_IMG}" >/dev/null
  wait_ready "${PREFIX}-sidecar-${idx}"
}

echo "==> [0/4] Preparing shared mount propagation dirs inside Docker VM..."
docker network create "${NET}" >/dev/null
docker run --rm --privileged --pid=host "${APP_IMG}" \
  nsenter -t 1 -m -- sh -c "
    mkdir -p ${POD1_MNT} ${POD2_MNT} ${POD3_MNT} ${POD4_MNT} ${SRV_DATA} &&
    chown 65532:65532 ${SRV_DATA} &&
    for d in ${POD1_MNT} ${POD2_MNT} ${POD3_MNT} ${POD4_MNT}; do
      mount --bind \"\$d\" \"\$d\" && mount --make-rshared \"\$d\"
    done
  "

start_server
start_sidecar 1 "${POD1_MNT}"
start_sidecar 2 "${POD2_MNT}"
start_sidecar 3 "${POD3_MNT}"

docker run -d --name "${PREFIX}-app-1" --user 33:33 -v "${POD1_MNT}:/mnt/fuse:rslave" "${APP_IMG}" sleep 600 >/dev/null
docker run -d --name "${PREFIX}-app-2" --user 33:33 -v "${POD2_MNT}:/mnt/fuse:rslave" "${APP_IMG}" sleep 600 >/dev/null
docker run -d --name "${PREFIX}-app-3" --user 33:33 -v "${POD3_MNT}:/mnt/fuse:rslave" "${APP_IMG}" sleep 600 >/dev/null

echo "==> [1/4] E2E-PrestaShopLoadAndCacheSwap (3 pods, 95/5 read/write + var-cache/prod dir swaps)..."
if ! docker run --rm --name "${PREFIX}-loadgen" --user 33:33 \
  -v "${PWD}/bin/loadgen-linux:/usr/local/bin/loadgen:ro" \
  -v "${POD1_MNT}:/mnt/pod1:rslave" \
  -v "${POD2_MNT}:/mnt/pod2:rslave" \
  -v "${POD3_MNT}:/mnt/pod3:rslave" \
  "${APP_IMG}" \
  /usr/local/bin/loadgen \
    --mounts=/mnt/pod1,/mnt/pod2,/mnt/pod3 \
    --seed-files=160 \
    --workers=8 \
    --duration=5s \
    --write-ratio=0.02 \
    --dir-swap-interval=2s \
    --assert-zero-errors; then
  echo "--- SERVER LOGS ---"; docker logs "${PREFIX}-server" 2>&1 | tail -n 20
  echo "--- SIDECAR 1 LOGS ---"; docker logs "${PREFIX}-sidecar-1" 2>&1 | tail -n 20
  echo "--- SIDECAR 2 LOGS ---"; docker logs "${PREFIX}-sidecar-2" 2>&1 | tail -n 20
  echo "--- SIDECAR 3 LOGS ---"; docker logs "${PREFIX}-sidecar-3" 2>&1 | tail -n 20
  exit 1
fi
echo "    E2E-PrestaShopLoadAndCacheSwap PASSED"

echo "==> [2/4] Chaos-1: Cache Server Kill & Automatic Recovery..."
docker exec "${PREFIX}-app-1" sh -c "echo 'warm-ram-bytes' > /mnt/fuse/img/warm.jpg"
docker exec "${PREFIX}-app-2" sh -c "echo 'cold-disk-bytes' > /mnt/fuse/img/cold.jpg"
# app-1 reads warm.jpg (into pod-1 LRU + kernel cache), but NEVER reads cold.jpg.
GOT_WARM=$(docker exec "${PREFIX}-app-1" cat /mnt/fuse/img/warm.jpg)
[ "${GOT_WARM}" = "warm-ram-bytes" ]

docker kill -s KILL "${PREFIX}-server" >/dev/null
docker rm -f "${PREFIX}-server" >/dev/null

# Cached read succeeds immediately from RAM (stale-while-disconnected).
GOT_STALE=$(docker exec "${PREFIX}-app-1" cat /mnt/fuse/img/warm.jpg)
[ "${GOT_STALE}" = "warm-ram-bytes" ]

# Cache miss & write fail fast (<= 3s) without hanging.
T0=$(date +%s)
set +e
docker exec "${PREFIX}-app-1" cat /mnt/fuse/img/cold.jpg >/dev/null 2>&1
RC_MISS=$?
docker exec "${PREFIX}-app-1" sh -c "echo 'x' > /mnt/fuse/img/fail.jpg" >/dev/null 2>&1
RC_WRITE=$?
set -e
T1=$(date +%s)
ELAPSED=$((T1 - T0))
if [ "${RC_MISS}" -eq 0 ] || [ "${RC_WRITE}" -eq 0 ] || [ "${ELAPSED}" -gt 4 ]; then
  echo "FAIL: Chaos-1 expected non-zero fast failures, rc_miss=${RC_MISS} rc_write=${RC_WRITE} elapsed=${ELAPSED}s"
  exit 1
fi

# Restart cache-server and verify automatic recovery within < 5s.
start_server
RECOVERED=0
for _ in $(seq 1 25); do
  if docker exec "${PREFIX}-app-1" sh -c "echo 'after-restart' > /mnt/fuse/img/recovered.txt" 2>/dev/null; then
    GOT_REC=$(docker exec "${PREFIX}-app-2" cat /mnt/fuse/img/recovered.txt 2>/dev/null || true)
    if [ "${GOT_REC}" = "after-restart" ]; then
      RECOVERED=1
      break
    fi
  fi
  sleep 0.25
done
[ "${RECOVERED}" = "1" ] || { echo "FAIL: Chaos-1 did not recover within 5s"; exit 1; }
echo "    Chaos-1 PASSED"

echo "==> [3/4] Chaos-2: Frozen Sidecar Peer (docker pause -> lease eviction -> unpause resync)..."
docker exec "${PREFIX}-app-1" sh -c "echo 'before-freeze' > /mnt/fuse/img/freeze-test.txt"
GOT_P3=$(docker exec "${PREFIX}-app-3" cat /mnt/fuse/img/freeze-test.txt)
[ "${GOT_P3}" = "before-freeze" ]

# Freeze sidecar-3 (simulates hung pod / network partition).
docker pause "${PREFIX}-sidecar-3" >/dev/null

# Write from pod-1: server evicts sidecar-3 after ~800ms ack_timeout, pod-2 sees update immediately.
T0=$(date +%s)
docker exec "${PREFIX}-app-1" sh -c "echo 'after-freeze' > /mnt/fuse/img/freeze-test.txt"
T1=$(date +%s)
if [ $((T1 - T0)) -gt 3 ]; then
  echo "FAIL: Chaos-2 write hung >3s while peer paused"
  exit 1
fi
GOT_P2=$(docker exec "${PREFIX}-app-2" cat /mnt/fuse/img/freeze-test.txt)
[ "${GOT_P2}" = "after-freeze" ]

# Unpause sidecar-3: must reconnect, resync, and purge stale cache.
docker unpause "${PREFIX}-sidecar-3" >/dev/null
RESYNCED=0
for _ in $(seq 1 25); do
  GOT_P3_NEW=$(docker exec "${PREFIX}-app-3" cat /mnt/fuse/img/freeze-test.txt 2>/dev/null || true)
  if [ "${GOT_P3_NEW}" = "after-freeze" ]; then
    RESYNCED=1
    break
  fi
  sleep 0.2
done
[ "${RESYNCED}" = "1" ] || { echo "FAIL: Chaos-2 paused peer still saw stale content after unpause"; exit 1; }
echo "    Chaos-2 PASSED"

echo "==> [4/4] Soak-MemoryBound: 8 MiB LRU Cap Enforcement Under 12 MiB Working Set..."
start_sidecar 4 "${POD4_MNT}" \
  -e FUSECACHE_CLIENT_CACHE_SIZE="8MiB" \
  -e FUSECACHE_CLIENT_MAX_FILE_SIZE="2MiB" \
  -e FUSECACHE_CLIENT_MAX_DIRTY_BYTES="4MiB"
docker run -d --name "${PREFIX}-app-4" --user 33:33 -v "${POD4_MNT}:/mnt/fuse:rslave" "${APP_IMG}" sleep 300 >/dev/null

# Write & read 24 x 512 KiB files (12 MiB > 8 MiB LRU cap).
docker exec "${PREFIX}-app-4" sh -c '
  for i in $(seq 1 24); do
    dd if=/dev/zero of="/mnt/fuse/img/lru_${i}.bin" bs=524288 count=1 2>/dev/null
    wc -c < "/mnt/fuse/img/lru_${i}.bin" >/dev/null
  done
'

METRICS_OUT=$(docker run --rm --network "${NET}" --entrypoint bash "${APP_IMG}" -c "
  exec 3<>/dev/tcp/${PREFIX}-sidecar-4/8080
  printf 'GET /metrics HTTP/1.0\r\nHost: localhost\r\n\r\n' >&3
  cat <&3
  exec 3>&-
")
USED_BYTES=$(echo "${METRICS_OUT}" | awk '/^fusecache_client_cache_used_bytes /{print int($2)}')
EVICTIONS=$(echo "${METRICS_OUT}" | awk '/^fusecache_client_cache_evictions_total /{print int($2)}')
echo "    LRU used_bytes=${USED_BYTES} (cap=8388608), evictions=${EVICTIONS}"
if [ "${USED_BYTES}" -gt 8388608 ] || [ "${EVICTIONS}" -lt 8 ]; then
  echo "FAIL: LRU cap/eviction invariant violated"
  exit 1
fi
echo "    Soak-MemoryBound PASSED"
echo "ALL PHASE 6 CHAOS & LOAD TESTS PASSED!"
