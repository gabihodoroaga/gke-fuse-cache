#!/usr/bin/env bash
set -euo pipefail

PROJECT_ID=""
CHANNELS=""
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --project)
      PROJECT_ID="$2"
      shift 2
      ;;
    --notification-channels)
      CHANNELS="$2"
      shift 2
      ;;
    *)
      echo "Usage: $0 --project <GCP_PROJECT_ID> [--notification-channels <ch1,ch2>]" >&2
      exit 1
      ;;
  esac
done

if [[ -z "${PROJECT_ID}" ]]; then
  echo "Error: --project is required" >&2
  exit 1
fi

echo "==> Creating Cloud Monitoring Dashboard in project ${PROJECT_ID}..."
gcloud monitoring dashboards create \
  --project="${PROJECT_ID}" \
  --config-from-file="${SCRIPT_DIR}/cloud-monitoring-dashboard.json"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

for policy_file in "${SCRIPT_DIR}"/alerts/*.json; do
  name="$(basename "${policy_file}")"
  target="${policy_file}"
  if [[ -n "${CHANNELS}" ]]; then
    target="${TMP_DIR}/${name}"
    python3 -c '
import json, sys
with open(sys.argv[1]) as f:
    data = json.load(f)
data["notificationChannels"] = [c.strip() for c in sys.argv[2].split(",") if c.strip()]
with open(sys.argv[3], "w") as f:
    json.dump(data, f, indent=2)
' "${policy_file}" "${CHANNELS}" "${target}"
  fi
  echo "==> Creating Alert Policy from ${name}..."
  gcloud alpha monitoring policies create \
    --project="${PROJECT_ID}" \
    --policy-from-file="${target}"
done

echo "Cloud Monitoring dashboard and alert policies deployed successfully."
