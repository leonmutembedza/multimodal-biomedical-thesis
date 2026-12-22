#!/usr/bin/env bash
set -Eeuo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

# The local Compose scheduler runs as 50000:0. Only initialize host-owned
# bind roots. Existing Airflow-owned trees and FUSE mounts have separate owners.
for layer in bronze silver gold; do
  [[ ! -L "$layer" ]] || { echo "Refusing symlinked layer: $layer" >&2; exit 1; }
  mkdir -p -m 0700 "$layer"
  if [[ "$(uname -s)" == Linux && -O "$layer" ]] && ! mountpoint -q "$layer"; then
    command -v setfacl >/dev/null || { echo "Install the Linux acl package for local Airflow storage." >&2; exit 1; }
    setfacl -m "u:50000:rwx,d:u:$(id -u):rwx,d:u:50000:rwx,d:g::---,d:o::---" "$layer"
  fi
done
