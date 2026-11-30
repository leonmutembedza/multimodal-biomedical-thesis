#!/usr/bin/env bash
set -euo pipefail

bucket_name="${1:-${GCS_BUCKET_NAME:-}}"
mount_path="${2:-${GCS_BUCKET_MOUNT:-}}"

if [[ -z "$bucket_name" || -z "$mount_path" ]]; then
  echo "Usage: GCS_BUCKET_NAME=name GCS_BUCKET_MOUNT=/path ./scripts/mount_gcs_bucket.sh [bucket] [mount-path]" >&2
  exit 2
fi
if ! command -v gcsfuse >/dev/null 2>&1; then
  echo "Cloud Storage FUSE is missing. Install gcsfuse before mounting the bucket." >&2
  exit 2
fi
if ! command -v gcloud >/dev/null 2>&1; then
  echo "Google Cloud CLI is missing. Install gcloud and authenticate with Application Default Credentials." >&2
  exit 2
fi
if [[ ! -e /dev/fuse ]]; then
  echo "FUSE device /dev/fuse is unavailable. Enable FUSE on this Linux machine, then retry." >&2
  exit 2
fi
if ! grep -Eq '^[[:space:]]*user_allow_other([[:space:]]|$)' /etc/fuse.conf 2>/dev/null; then
  echo "FUSE is not configured to allow access from Docker's Airflow user." >&2
  echo "Enable it with: grep -q '^user_allow_other$' /etc/fuse.conf || echo user_allow_other | sudo tee -a /etc/fuse.conf" >&2
  exit 2
fi

mkdir -p "$mount_path"
if mountpoint -q "$mount_path"; then
  echo "Already mounted: $mount_path"
  exit 0
fi

gcsfuse \
  --implicit-dirs \
  --uid "$(id -u)" \
  --gid 0 \
  --file-mode 0660 \
  --dir-mode 0770 \
  --rename-dir-limit 200000 \
  -o allow_other \
  "$bucket_name" "$mount_path"

for layer in bronze silver gold; do
  if [[ ! -d "$mount_path/$layer" ]]; then
    echo "Expected bucket prefix is missing: gs://$bucket_name/$layer/" >&2
    exit 1
  fi
done

echo "Mounted gs://$bucket_name at $mount_path"
