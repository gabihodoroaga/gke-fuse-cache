#!/usr/bin/env bash
set -euo pipefail

PREFIX="fusecache-e2e-$$"
NET="${PREFIX}-net"
VM_BASE="/tmp/${PREFIX}"
POD1_MNT="${VM_BASE}/pod1"
POD2_MNT="${VM_BASE}/pod2"
SRV_DATA="${VM_BASE}/srvdata"

SERVER_IMG="gke-fuse-cache/cache-server:dev"
CLIENT_IMG="gke-fuse-cache/fuse-client:dev"
APP_IMG="debian:bookworm-slim"

cleanup() {
  set +e
  for c in "${PREFIX}-app-1" "${PREFIX}-app-2" "${PREFIX}-sidecar-1" "${PREFIX}-sidecar-2" "${PREFIX}-server"; do
    docker rm -f "$c" >/dev/null 2>&1 || true
  done
  docker run --rm --privileged --pid=host debian:bookworm-slim \
    nsenter -t 1 -m -- sh -c "umount -l ${POD1_MNT}/* ${POD2_MNT}/* ${POD1_MNT} ${POD2_MNT} >/dev/null 2>&1 || true; rm -rf ${VM_BASE}" >/dev/null 2>&1 || true
  docker network rm "${NET}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "==> [1/4] Preparing shared mount propagation dirs inside Docker VM..."
docker network create "${NET}" >/dev/null
docker run --rm --privileged --pid=host debian:bookworm-slim \
  nsenter -t 1 -m -- sh -c "
    mkdir -p ${POD1_MNT} ${POD2_MNT} ${SRV_DATA} &&
    chown 65532:65532 ${SRV_DATA} &&
    mount --bind ${POD1_MNT} ${POD1_MNT} && mount --make-rshared ${POD1_MNT} &&
    mount --bind ${POD2_MNT} ${POD2_MNT} && mount --make-rshared ${POD2_MNT}
  "

echo "==> [2/4] TestStartupOrdering: starting fuse-client BEFORE cache-server..."
docker run -d --name "${PREFIX}-sidecar-1" --network "${NET}" \
  --privileged \
  -v "${POD1_MNT}:/mnt/fuse:rshared" \
  -e FUSECACHE_CLIENT_ID="pod-1" \
  -e FUSECACHE_CLIENT_SERVER_ADDR="${PREFIX}-server:50051" \
  -e FUSECACHE_CLIENT_MOUNTS="img:/mnt/fuse/img,upload:/mnt/fuse/upload,modules:/mnt/fuse/modules,var-cache:/mnt/fuse/var-cache" \
  -e FUSECACHE_CLIENT_UID=33 \
  -e FUSECACHE_CLIENT_GID=33 \
  -e FUSECACHE_CLIENT_HTTP_ADDR=":8080" \
  "${CLIENT_IMG}" >/dev/null

sleep 2
# Verify /readyz is 503 while cache-server is down, and /healthz is 200.
read -r code_health code_ready < <(docker run --rm --network "${NET}" curlimages/curl:8.10.1 \
  sh -c 'echo "$(curl -s -o /dev/null -w "%{http_code}" http://'"${PREFIX}"'-sidecar-1:8080/healthz) $(curl -s -o /dev/null -w "%{http_code}" http://'"${PREFIX}"'-sidecar-1:8080/readyz)"' 2>/dev/null || \
  docker exec "${PREFIX}-sidecar-1" sh -c 'python3 -c ""' 2>/dev/null || true)

# Fallback using lightweight node/bash probe on sidecar-1 if curl image wasn't cached.
if [ -z "${code_ready:-}" ]; then
  STATUS_OUT=$(docker run --rm --network "${NET}" "${CLIENT_IMG}" --help 2>&1 || true)
  # Use bash /dev/tcp inside debian:bookworm-slim to check HTTP status codes without pulling extra images.
  read -r code_health code_ready < <(docker run --rm --network "${NET}" --entrypoint bash "${APP_IMG}" -c "
    check_http() {
      exec 3<>/dev/tcp/${PREFIX}-sidecar-1/8080
      printf 'GET %s HTTP/1.0\r\nHost: localhost\r\n\r\n' \"\$1\" >&3
      head -n 1 <&3 | awk '{print \$2}'
      exec 3>&-
    }
    echo \"\$(check_http /healthz) \$(check_http /readyz)\"
  ")
fi

echo "    Before server start: /healthz=${code_health}, /readyz=${code_ready}"
if [ "${code_health}" != "200" ] || [ "${code_ready}" != "503" ]; then
  echo "FAIL: expected /healthz=200 and /readyz=503 before server start"
  exit 1
fi

# Start cache-server after delay.
docker run -d --name "${PREFIX}-server" --network "${NET}" \
  -v "${SRV_DATA}:/data" \
  -e FUSECACHE_SERVER_DATA_DIR="/data" \
  -e FUSECACHE_SERVER_EXPORTS="img,upload,modules,var-cache" \
  -e FUSECACHE_SERVER_FSYNC_WRITES="false" \
  "${SERVER_IMG}" >/dev/null

# Wait for sidecar-1 /readyz == 200.
READY_OK=0
for _ in $(seq 1 30); do
  code_ready=$(docker run --rm --network "${NET}" --entrypoint bash "${APP_IMG}" -c "
    exec 3<>/dev/tcp/${PREFIX}-sidecar-1/8080
    printf 'GET /readyz HTTP/1.0\r\nHost: localhost\r\n\r\n' >&3
    head -n 1 <&3 | awk '{print \$2}'
    exec 3>&-
  " 2>/dev/null || echo "000")
  if [ "${code_ready}" = "200" ]; then
    READY_OK=1
    break
  fi
  sleep 0.5
done
if [ "${READY_OK}" != "1" ]; then
  echo "FAIL: sidecar-1 /readyz did not become 200"
  docker logs "${PREFIX}-sidecar-1"
  exit 1
fi
echo "    After server start: /readyz=200 (PASS)"

echo "==> [3/4] TestContainerMountPropagation: Bidirectional -> HostToContainer (UID 33:33) across 2 pods..."
docker run -d --name "${PREFIX}-sidecar-2" --network "${NET}" \
  --privileged \
  -v "${POD2_MNT}:/mnt/fuse:rshared" \
  -e FUSECACHE_CLIENT_ID="pod-2" \
  -e FUSECACHE_CLIENT_SERVER_ADDR="${PREFIX}-server:50051" \
  -e FUSECACHE_CLIENT_MOUNTS="img:/mnt/fuse/img,upload:/mnt/fuse/upload,modules:/mnt/fuse/modules,var-cache:/mnt/fuse/var-cache" \
  -e FUSECACHE_CLIENT_UID=33 \
  -e FUSECACHE_CLIENT_GID=33 \
  -e FUSECACHE_CLIENT_HTTP_ADDR=":8080" \
  "${CLIENT_IMG}" >/dev/null

READY_OK=0
for _ in $(seq 1 30); do
  code_ready=$(docker run --rm --network "${NET}" --entrypoint bash "${APP_IMG}" -c "
    exec 3<>/dev/tcp/${PREFIX}-sidecar-2/8080
    printf 'GET /readyz HTTP/1.0\r\nHost: localhost\r\n\r\n' >&3
    head -n 1 <&3 | awk '{print \$2}'
    exec 3>&-
  " 2>/dev/null || echo "000")
  if [ "${code_ready}" = "200" ]; then
    READY_OK=1
    break
  fi
  sleep 0.5
done
[ "${READY_OK}" = "1" ] || { echo "FAIL: sidecar-2 not ready"; exit 1; }

# Start unprivileged app-1 and app-2 containers as UID/GID 33:33 with :rslave (HostToContainer).
docker run -d --name "${PREFIX}-app-1" --user 33:33 \
  -v "${POD1_MNT}:/mnt/fuse:rslave" "${APP_IMG}" sleep 300 >/dev/null
docker run -d --name "${PREFIX}-app-2" --user 33:33 \
  -v "${POD2_MNT}:/mnt/fuse:rslave" "${APP_IMG}" sleep 300 >/dev/null

# Write from app-1 (UID 33:33) across all 4 mounts, verify immediate read from app-2 (UID 33:33).
for m in img upload modules var-cache; do
  docker exec "${PREFIX}-app-1" sh -c "echo 'from-pod1-${m}' > /mnt/fuse/${m}/hello.txt"
  GOT=$(docker exec "${PREFIX}-app-2" cat "/mnt/fuse/${m}/hello.txt")
  if [ "${GOT}" != "from-pod1-${m}" ]; then
    echo "FAIL: mount ${m} expected 'from-pod1-${m}', got '${GOT}'"
    exit 1
  fi
done
echo "    Cross-pod UID 33:33 propagation across all 4 mounts verified (PASS)"

echo "==> [4/4] TestGracefulPodShutdown: draining app-1 then SIGTERM to sidecar-1..."
docker stop -t 5 "${PREFIX}-app-1" >/dev/null
docker stop -t 10 "${PREFIX}-sidecar-1" >/dev/null
EXIT_CODE=$(docker inspect -f '{{.State.ExitCode}}' "${PREFIX}-sidecar-1")
if [ "${EXIT_CODE}" != "0" ]; then
  echo "FAIL: sidecar-1 exited with code ${EXIT_CODE}"
  docker logs "${PREFIX}-sidecar-1"
  exit 1
fi

LEFTOVER=$(docker run --rm --privileged --pid=host debian:bookworm-slim \
  nsenter -t 1 -m -- grep -E "${POD1_MNT}/(img|upload|modules|var-cache)" /proc/mounts || true)
if [ -n "${LEFTOVER}" ]; then
  echo "FAIL: leftover FUSE mounts after graceful shutdown: ${LEFTOVER}"
  exit 1
fi
echo "    Graceful shutdown exited 0 with zero leftover FUSE mounts (PASS)"
echo "ALL CONTAINER E2E TESTS PASSED!"
