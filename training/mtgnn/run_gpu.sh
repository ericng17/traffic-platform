#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"
export CUBLAS_WORKSPACE_CONFIG=:4096:8
PYTHON_BIN="${PYTHON_BIN:-python}"
MTGNN_CONFIG="${MTGNN_CONFIG:-$ROOT/config/experiments/mtgnn-28.yaml}"
"$PYTHON_BIN" -c 'import torch; assert torch.cuda.is_available(), "CUDA torch required"; print(torch.__version__, torch.cuda.get_device_name(0))'
if [[ -f PACKAGE_MANIFEST.json ]]; then
    "$PYTHON_BIN" scripts/train_mtgnn.py verify-package
fi
"$PYTHON_BIN" scripts/train_mtgnn.py preflight --device cuda --config "$MTGNN_CONFIG" --output data/validation/mtgnn-gpu-preflight.json
exec "$PYTHON_BIN" scripts/train_mtgnn.py train --device cuda --config "$MTGNN_CONFIG" --output data/training/mtgnn-28-seed42 "$@"
