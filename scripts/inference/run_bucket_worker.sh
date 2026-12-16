#!/usr/bin/env bash
set -euo pipefail

# One process per physical GPU. On separate GPU hosts, use device 0 for each host.
TRAFFIC_SHARD_INDEX="${1:?Usage: run_bucket_worker.sh SHARD_INDEX [GPU_DEVICE] [PERSISTENT_WORKDIR]}"
TRAFFIC_GPU_DEVICE="${2:-0}"
TRAFFIC_WORKDIR="${3:?A persistent workspace path is required}"
case "$TRAFFIC_SHARD_INDEX" in 0|1) ;; *) echo 'Shard must be 0 or 1' >&2; exit 2;; esac
case "$TRAFFIC_GPU_DEVICE" in ''|*[!0-9]*) echo 'GPU device must be an integer' >&2; exit 2;; esac
TRAFFIC_REPO_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$TRAFFIC_REPO_ROOT"
export CUDA_VISIBLE_DEVICES="$TRAFFIC_GPU_DEVICE"
export PYTHONUNBUFFERED=1
export HF_HUB_DISABLE_PROGRESS_BARS=1
export HF_XET_CHUNK_CACHE_SIZE_BYTES=0
export HF_XET_SHARD_CACHE_SIZE_LIMIT=67108864
export HF_HOME="$TRAFFIC_WORKDIR/shard-$TRAFFIC_SHARD_INDEX/hf"
export OMP_NUM_THREADS=2
export YOLO_CONFIG_DIR="$TRAFFIC_WORKDIR/shard-$TRAFFIC_SHARD_INDEX/ultralytics"
exec .venv/bin/python -m traffic_platform.bucket_inference watch \
  --config config/inference-138.json --shard-index "$TRAFFIC_SHARD_INDEX" --workdir "$TRAFFIC_WORKDIR"
