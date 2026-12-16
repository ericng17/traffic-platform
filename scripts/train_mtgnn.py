"""Standalone MTGNN trainer; preserves the CUDA torch provided by the GPU runtime."""

import os
from pathlib import Path
import sys

os.environ.setdefault("CUBLAS_WORKSPACE_CONFIG", ":4096:8")
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from traffic_platform.experiments.mtgnn.train import main  # noqa: E402

if __name__ == "__main__":
    main()
