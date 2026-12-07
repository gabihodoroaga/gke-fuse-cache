#!/usr/bin/env bash
set -euo pipefail

FORMAT="env"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --format)
      FORMAT="${2:-}"
      shift 2
      ;;
    --version-only)
      FORMAT="version"
      shift
      ;;
    --commit-only)
      FORMAT="commit"
      shift
      ;;
    *)
      echo "Unknown argument: $1" >&2
      exit 1
      ;;
  esac
done

COMMIT="${SHORT_SHA:-}"
if [[ -z "${COMMIT}" ]]; then
  COMMIT="$(git rev-parse --short=7 HEAD 2>/dev/null || echo "unknown")"
elif [[ ${#COMMIT} -gt 12 ]]; then
  COMMIT="${COMMIT:0:7}"
fi

NEAREST_TAG="$(git describe --tags --abbrev=0 --match '[v0-9]*' 2>/dev/null || true)"
if [[ -n "${NEAREST_TAG}" ]]; then
  TAG_COMMIT="$(git rev-list -n 1 "${NEAREST_TAG}")"
  LATEST_TAG="$(git tag --points-at "${TAG_COMMIT}" --sort=-v:refname | grep -E '^v?[0-9]+\.[0-9]+(\.[0-9]+)?$' | head -n 1 || true)"
  if [[ -z "${LATEST_TAG}" ]]; then
    LATEST_TAG="${NEAREST_TAG}"
  fi
  CLEAN_TAG="${LATEST_TAG#v}"
  IFS='.' read -r MAJOR MINOR BASE_PATCH _ <<< "${CLEAN_TAG}"
  BASE_PATCH="${BASE_PATCH:-0}"
  COMMITS_SINCE_TAG="$(git rev-list "${TAG_COMMIT}..HEAD" --count)"
  PATCH=$(( BASE_PATCH + COMMITS_SINCE_TAG ))
  VERSION="${MAJOR}.${MINOR}.${PATCH}"
else
  COMMIT_COUNT="$(git rev-list HEAD --count 2>/dev/null || echo 0)"
  VERSION="0.0.${COMMIT_COUNT}"
fi

case "${FORMAT}" in
  env)
    printf 'VERSION=%s\nCOMMIT=%s\n' "${VERSION}" "${COMMIT}"
    ;;
  version)
    printf '%s\n' "${VERSION}"
    ;;
  commit)
    printf '%s\n' "${COMMIT}"
    ;;
  *)
    echo "Unknown format: ${FORMAT}" >&2
    exit 1
    ;;
esac
