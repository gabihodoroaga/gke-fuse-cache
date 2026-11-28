# Production Cutover & Rollback Runbook (GKE Standard + GCP Cloud Monitoring)

This runbook covers deploying `cache-server` and migrating PrestaShop pods from NFS to the `fuse-client` native FUSE3 sidecar on **GKE Standard**, using **Google Cloud Managed Service for Prometheus (GMP)** and **Cloud Monitoring**.

---

## 1. Prerequisites

- **GKE Standard cluster** (Kubernetes `>= 1.29` so native sidecars `initContainers[].restartPolicy: Always` are GA).
- **Google Cloud Managed Service for Prometheus (GMP)** enabled on the cluster (`--enable-managed-prometheus`, enabled by default on modern GKE clusters).
- **Container privileges**: Cluster/Namespace must permit `CAP_SYS_ADMIN`, `/dev/fuse` `hostPath`, and `Bidirectional` / `HostToContainer` mount propagation on the PrestaShop node pool (no Autopilot restrictions).
- **Container Registry / Cloud Build**: Images are published to `eu.gcr.io/aparaturafiscala-178410/gke-fuse-cache-server` and `eu.gcr.io/aparaturafiscala-178410/gke-fuse-cache-client` via [cloudbuild.yaml](file:///Users/gabrielhodoroaga/Projects/gke-fuse-cache/cloudbuild.yaml).

---

## 2. Build & Push Container Images (Cloud Build)

Create the Cloud Build trigger for pushes to `main` on Cloud Source Repositories (`gke-fuse-cache`):

```sh
./deploy/cloudbuild/create-trigger.sh --project aparaturafiscala-178410
```

Push to `main` (or trigger a manual build with `gcloud builds submit --project=aparaturafiscala-178410 --config=cloudbuild.yaml .`) to build and push:

- `eu.gcr.io/aparaturafiscala-178410/gke-fuse-cache-server:<SHORT_SHA>` and `:latest`
- `eu.gcr.io/aparaturafiscala-178410/gke-fuse-cache-client:<SHORT_SHA>` and `:latest`

[cache-server.yaml](file:///Users/gabrielhodoroaga/Projects/gke-fuse-cache/deploy/k8s/cache-server.yaml) and [prestashop-deployment.yaml](file:///Users/gabrielhodoroaga/Projects/gke-fuse-cache/deploy/k8s/prestashop-deployment.yaml) default to `:latest`; to pin an immutable commit tag via Kustomize before applying, update `newTag` in [kustomization.yaml](file:///Users/gabrielhodoroaga/Projects/gke-fuse-cache/deploy/k8s/kustomization.yaml).

---

## 3. Deploy Cloud Monitoring Dashboard & Alert Policies

Create your Notification Channel(s) in Cloud Monitoring (Email, Slack, PagerDuty) and note their resource names (`projects/<PROJECT_ID>/notificationChannels/<ID>`), then run:

```sh
./deploy/observability/deploy-observability.sh \
  --project "${PROJECT_ID}" \
  --notification-channels "projects/${PROJECT_ID}/notificationChannels/1234567890"
```

This creates:
- **Dashboard**: `GKE FUSE Cache - PrestaShop`
- **5 PromQL Alert Policies**:
  1. Low Sidecar Cache Hit Ratio (`< 85%` over 10m)
  2. High Invalidation Barrier Latency (`p99 > 200ms` over 5m)
  3. Peer Lease Evictions (`> 0`)
  4. Sidecar Disconnected (`connection_state != 1` for `> 30s`)
  5. Sidecar Memory Utilization High (`> 85%` of container limit for 5m)

---

## 4. Deploy Namespace, NetworkPolicy & Cache Server

1. Apply namespace, `NetworkPolicy`, `PodMonitoring`, and `cache-server` `StatefulSet`:
   ```sh
   kubectl apply -f deploy/k8s/namespace.yaml
   kubectl apply -f deploy/k8s/networkpolicy.yaml
   kubectl apply -f deploy/k8s/podmonitoring.yaml
   kubectl apply -f deploy/k8s/cache-server.yaml
   kubectl -n prestashop rollout status statefulset/cache-server
   ```
2. **Seed Existing NFS Data to `cache-pd`**:
   Scale `cache-server` down briefly (or copy via a temporary pod mounting both the old NFS PVC and `cache-pd` PVC) so all 4 exports exist under `/data/{img,upload,modules,var-cache}`:
   ```sh
   # Example inside a temporary migration pod with /old-nfs and /new-pd mounted:
   for dir in img upload modules var-cache; do
     mkdir -p "/new-pd/${dir}"
   done
   rsync -a --delete /old-nfs/img/       /new-pd/img/
   rsync -a --delete /old-nfs/upload/    /new-pd/upload/
   rsync -a --delete /old-nfs/modules/   /new-pd/modules/
   # Ownership on PD is non-critical since fuse-client presents fixed 33:33,
   # but ensure cache-server (UID 65532) can read/write all files:
   chown -R 65532:65532 /new-pd
   ```
3. Scale `cache-server` back to `1` replica and verify `/healthz` and cold startup scan logs:
   ```sh
   kubectl -n prestashop logs statefulset/cache-server
   ```

---

## 5. Roll Out PrestaShop With Native FUSE Sidecar

1. Deploy `fuse-client-config` and the `prestashop` `Deployment`:
   ```sh
   kubectl apply -f deploy/k8s/prestashop-deployment.yaml
   kubectl -n prestashop rollout status deployment/prestashop
   ```
2. Verify all 4 FUSE mounts are active as `www-data` (`33:33`) inside a PrestaShop pod:
   ```sh
   POD=$(kubectl -n prestashop get pod -l app.kubernetes.io/name=prestashop -o jsonpath='{.items[0].metadata.name}')
   kubectl -n prestashop exec "$POD" -c prestashop -- ls -la /var/www/html/img /var/www/html/upload /var/www/html/modules /var/www/html/var/cache
   ```
3. Verify GMP is ingesting `fusecache_*` metrics in Cloud Monitoring Metrics Explorer (`prometheus.googleapis.com/fusecache_client_connection_state/gauge`).

---

## 6. Post-Cutover Staging Validation

- **Image Upload**: Upload a product image in PrestaShop Back Office, then `curl` the image URL across all pod IPs to verify immediate visibility.
- **Cache Clear**: Trigger **Advanced Parameters → Performance → Clear Cache** in PrestaShop under load and verify `var/cache/prod` swaps cleanly with zero stuck mounts.
- **Fail-Fast Check**: Run `kubectl -n prestashop delete pod cache-server-0` under traffic and confirm cached assets remain `200 OK`, uncached/write requests fail fast (`<= 2s`), and all pods reconnect automatically once `cache-server-0` is `Ready`.

---

## 7. Instant Rollback Procedure

If an unexpected issue occurs during cutover:
1. Re-apply your previous PrestaShop `Deployment` manifest pointing back to the NFS PVC (keeping `cache-server` running or scaling it down):
   ```sh
   kubectl -n prestashop rollout undo deployment/prestashop
   ```
2. Wait for pods to roll back (`kubectl -n prestashop rollout status deployment/prestashop`).
3. If any files were written during the FUSE window, sync `/new-pd/{img,upload,modules}` back to `/old-nfs` before scaling down `cache-server`.
