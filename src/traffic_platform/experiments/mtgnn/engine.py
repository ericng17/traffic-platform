"""MTGNN configuration and provenance using the frozen comparison protocol."""

from pathlib import Path

import yaml

from ...models.mtgnn import MTGNN
from ...training.common import sha256
from ...training.engine import (backup_run, evaluate, initialize, loader, masked_loss,
                               monitor_score, restore_rng, rng_state, save_checkpoint, validate_config_data)

__all__ = ["backup_run", "evaluate", "initialize", "loader", "masked_loss", "monitor_score",
           "restore_rng", "rng_state", "save_checkpoint", "validate_config_data", "load_config",
           "model_from_config", "source_hashes"]

ROOT = Path(__file__).resolve().parents[4]
MODEL_KEYS = ("learned_graph", "graph_depth", "subgraph_size", "node_dim", "dilation_exponential",
              "conv_channels", "residual_channels", "skip_channels", "end_channels", "layers",
              "propagation_alpha", "tanh_alpha", "layer_norm_affine", "dropout")


def load_config(path):
    c = yaml.safe_load(Path(path).read_text())
    if c["model"] != "mtgnn" or c["graph"] != "knn4" or c.get("curriculum_learning") is not False:
        raise ValueError("INVALID_MTGNN_CONFIG")
    if not c["report_horizons"] or min(c["report_horizons"]) < 1 or max(c["report_horizons"]) > c["horizon"]:
        raise ValueError("REPORT_HORIZON_EXCEEDS_OUTPUT")
    for key in ("epochs", "history", "horizon", "batch_size", "patience", "lr_step_epochs"):
        if type(c[key]) is not int or c[key] <= 0:
            raise ValueError("INVALID_POSITIVE_INTEGER: " + key)
    for key in MODEL_KEYS:
        if key not in c:
            raise ValueError("MISSING_MODEL_OPTION: " + key)
    return c


def model_from_config(c, data):
    return MTGNN(data["adjacency"], history=c["history"], horizon=c["horizon"],
                  incoming=4 + 2 * c["quality_features"], **{k:c[k] for k in MODEL_KEYS})


def source_hashes():
    paths = [*Path(__file__).parent.glob("*.py"),
             * (ROOT / "src/traffic_platform/training").glob("*.py"),
             * (ROOT / "src/traffic_platform/models/mtgnn_vendor").glob("*.py"),
             ROOT / "src/traffic_platform/models/mtgnn.py",
             ROOT / "src/traffic_platform/models/dstfgcn.py",
             ROOT / "scripts/train_mtgnn.py"]
    return {p.relative_to(ROOT).as_posix(): sha256(p) for p in sorted(paths)}
