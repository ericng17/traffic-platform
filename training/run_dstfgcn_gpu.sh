#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export PYTHONPATH="$ROOT/src${PYTHONPATH:+:$PYTHONPATH}"
export CUBLAS_WORKSPACE_CONFIG=:4096:8
PYTHON_BIN="${PYTHON_BIN:-python}"
"$PYTHON_BIN" -c 'import torch; assert torch.cuda.is_available(), "CUDA-enabled PyTorch required"; print(torch.__version__, torch.cuda.get_device_name(0))'
if [[ -f PACKAGE_MANIFEST.json ]]; then
    "$PYTHON_BIN" scripts/train_dstfgcn.py verify-package --root "$ROOT"
fi
"$PYTHON_BIN" scripts/train_dstfgcn.py preflight --device cuda --output data/validation/dstfgcn-gpu-preflight.json
exec "$PYTHON_BIN" scripts/train_dstfgcn.py train --device cuda --output data/training/dstfgcn-28-seed42 "$@"
