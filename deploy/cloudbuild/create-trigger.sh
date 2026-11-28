#!/usr/bin/env bash
set -euo pipefail

PROJECT_ID="aparaturafiscala-178410"
REPO_NAME="gke-fuse-cache"
BRANCH_PATTERN="^main$"
TRIGGER_NAME="gke-fuse-cache-main"
BUILD_CONFIG="cloudbuild.yaml"
REGION="europe-west3"
SERVICE_ACCOUNT=""
RECREATE=false
SKIP_ENABLE_APIS=false
DRY_RUN=false

usage() {
  cat <<EOF
Usage: $0 [OPTIONS]

Create a Google Cloud Build trigger for ${REPO_NAME} on Cloud Source Repositories.

Options:
  --project <ID>               GCP project ID (default: ${PROJECT_ID})
  --repo <NAME>                Cloud Source Repository name (default: ${REPO_NAME})
  --branch-pattern <REGEX>     Branch regex to trigger builds (default: ${BRANCH_PATTERN})
  --trigger-name <NAME>        Cloud Build trigger name (default: ${TRIGGER_NAME})
  --build-config <PATH>        Path to cloudbuild.yaml in repo (default: ${BUILD_CONFIG})
  --region <REGION>            Cloud Build trigger region (optional; defaults to global)
  --service-account <RESOURCE> Custom Cloud Build service account resource name (optional)
  --recreate                   Delete existing trigger with the same name before creating
  --skip-enable-apis           Skip enabling Cloud Build / Registry APIs
  --dry-run                    Print gcloud commands without executing them
  -h, --help                   Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --project)
      PROJECT_ID="$2"
      shift 2
      ;;
    --repo)
      REPO_NAME="$2"
      shift 2
      ;;
    --branch-pattern)
      BRANCH_PATTERN="$2"
      shift 2
      ;;
    --trigger-name)
      TRIGGER_NAME="$2"
      shift 2
      ;;
    --build-config)
      BUILD_CONFIG="$2"
      shift 2
      ;;
    --region)
      REGION="$2"
      shift 2
      ;;
    --service-account)
      SERVICE_ACCOUNT="$2"
      shift 2
      ;;
    --recreate)
      RECREATE=true
      shift
      ;;
    --skip-enable-apis)
      SKIP_ENABLE_APIS=true
      shift
      ;;
    --dry-run)
      DRY_RUN=true
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

SERVER_IMAGE="eu.gcr.io/${PROJECT_ID}/gke-fuse-cache-server"
CLIENT_IMAGE="eu.gcr.io/${PROJECT_ID}/gke-fuse-cache-client"

run_cmd() {
  if [[ "${DRY_RUN}" == "true" ]]; then
    printf '[dry-run]'
    printf ' %q' "$@"
    printf '\n'
    return 0
  fi
  "$@"
}

if [[ "${SKIP_ENABLE_APIS}" != "true" ]]; then
  echo "==> Enabling Cloud Build & Container Registry APIs in project ${PROJECT_ID}..."
  run_cmd gcloud services enable \
    --project="${PROJECT_ID}" \
    cloudbuild.googleapis.com \
    artifactregistry.googleapis.com \
    containerregistry.googleapis.com
fi

region_args=()
if [[ -n "${REGION}" ]]; then
  region_args+=(--region="${REGION}")
fi

if [[ "${DRY_RUN}" != "true" ]]; then
  if gcloud builds triggers describe "${TRIGGER_NAME}" --project="${PROJECT_ID}" "${region_args[@]}" >/dev/null 2>&1; then
    if [[ "${RECREATE}" == "true" ]]; then
      echo "==> Deleting existing trigger ${TRIGGER_NAME}..."
      gcloud builds triggers delete "${TRIGGER_NAME}" \
        --project="${PROJECT_ID}" \
        "${region_args[@]}" \
        --quiet
    else
      echo "Trigger ${TRIGGER_NAME} already exists in project ${PROJECT_ID}. Re-run with --recreate to replace it."
      exit 0
    fi
  fi
elif [[ "${RECREATE}" == "true" ]]; then
  run_cmd gcloud builds triggers delete "${TRIGGER_NAME}" \
    --project="${PROJECT_ID}" \
    "${region_args[@]}" \
    --quiet
fi

create_args=(
  gcloud builds triggers create cloud-source-repositories
  --project="${PROJECT_ID}"
  --name="${TRIGGER_NAME}"
  --description="Build and push gke-fuse-cache server and client images on push to main"
  --repo="${REPO_NAME}"
  --branch-pattern="${BRANCH_PATTERN}"
  --build-config="${BUILD_CONFIG}"
  --substitutions="_SERVER_IMAGE=${SERVER_IMAGE},_CLIENT_IMAGE=${CLIENT_IMAGE}"
)
if [[ -n "${REGION}" ]]; then
  create_args+=(--region="${REGION}")
fi
if [[ -n "${SERVICE_ACCOUNT}" ]]; then
  create_args+=(--service-account="${SERVICE_ACCOUNT}")
fi

echo "==> Creating Cloud Build trigger ${TRIGGER_NAME}..."
run_cmd "${create_args[@]}"
echo "Cloud Build trigger ${TRIGGER_NAME} configured for ${SERVER_IMAGE} and ${CLIENT_IMAGE}."
