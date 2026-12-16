"""Shared deterministic training operations for the DSTFGCN experiment."""

import os
from pathlib import Path
import random
import shutil

import numpy as np
import torch
from torch.utils.data import DataLoader
import yaml

from ..models.dstfgcn import DSTFGCN
from .common import CLASSES, fingerprint, sha256
from .metrics import Metrics


def source_hashes():
    root = Path(__file__).resolve().parents[3]
    paths = [*Path(__file__).parent.glob("*.py"), root / "src/traffic_platform/models/dstfgcn.py",
             root / "scripts/train_dstfgcn.py"]
    return {p.relative_to(root).as_posix(): sha256(p) for p in sorted(paths)}


def load_config(path):
    c = yaml.safe_load(Path(path).read_text())
    if c["model"] != "dstfgcn" or c["graph"] not in ("knn4", "identity") or c["calendar_slots"] != 10080:
        raise ValueError("INVALID_DSTFGCN_CONFIG")
    if not c["report_horizons"] or min(c["report_horizons"]) < 1 or max(c["report_horizons"]) > c["horizon"]:
        raise ValueError("REPORT_HORIZON_EXCEEDS_OUTPUT")
    for key in ("epochs", "history", "horizon", "batch_size", "patience", "lr_step_epochs"):
        if type(c[key]) is not int or c[key] <= 0:
            raise ValueError("INVALID_POSITIVE_INTEGER: " + key)
    return c


def validate_config_data(c, data, meta):
    graph_id = fingerprint([meta["node_ids"], data["adjacency"].tolist()])
    if c["dataset_id"] != meta["dataset_id"] or len(meta["node_ids"]) != c["expected_nodes"]:
        raise ValueError("CONFIG_DATASET_OR_NODE_MISMATCH")
    if c["graph_id"] != graph_id:
        raise ValueError("CONFIG_GRAPH_MISMATCH")


def model_from_config(c, data):
    keys = ("history", "horizon", "hidden", "layers", "embedding_dim", "temporal_dims",
            "calendar_slots", "skip_channels", "dropout")
    graph = data["adjacency"] if c["graph"] == "knn4" else np.eye(len(data["node_ids"]))
    return DSTFGCN(graph, incoming=4 + 2 * c["quality_features"], **{k: c[k] for k in keys})


def initialize(seed, threads, device):
    if device == "cuda" and not torch.cuda.is_available():
        raise ValueError("CUDA_UNAVAILABLE: provide a CUDA-enabled PyTorch runtime")
    if threads < 1:
        raise ValueError("CPU_THREADS_MUST_BE_POSITIVE")
    random.seed(seed)
    np.random.seed(seed)
    torch.manual_seed(seed)
    torch.set_num_threads(threads)
    torch.backends.cudnn.benchmark = False
    torch.backends.cudnn.deterministic = True
    torch.use_deterministic_algorithms(True)
    return torch.device(device)


def loader(dataset, config, training=False, epoch=0):
    return DataLoader(dataset, batch_size=config["batch_size"], shuffle=training, num_workers=0,
                      generator=torch.Generator().manual_seed(config["seed"] + epoch))


def masked_loss(prediction, target, mask):
    good = mask & torch.isfinite(target)
    return (prediction[good] - target[good]).abs().mean() if good.any() else None


def save_checkpoint(path, checkpoint):
    path = Path(path)
    tmp = path.with_suffix(".pt.partial")
    with tmp.open("wb") as stream:
        torch.save(checkpoint, stream)
        stream.flush()
        os.fsync(stream.fileno())
    tmp.replace(path)


def rng_state():
    n = np.random.get_state()
    return {"python": random.getstate(), "torch": torch.random.get_rng_state(),
            "numpy": [n[0], n[1].tolist(), int(n[2]), int(n[3]), float(n[4])],
            "cuda": torch.cuda.get_rng_state_all() if torch.cuda.is_available() else []}


def restore_rng(state):
    random.setstate(state["python"])
    torch.random.set_rng_state(state["torch"].cpu())
    n = state["numpy"]
    np.random.set_state((n[0], np.asarray(n[1], np.uint32), n[2], n[3], n[4]))
    if state["cuda"] and torch.cuda.is_available():
        torch.cuda.set_rng_state_all([v.cpu() for v in state["cuda"]])


@torch.no_grad()
def evaluate(model, batches, data, device, horizons, max_batches=None):
    model.eval()
    metrics = Metrics(horizons)
    mean, std = [torch.as_tensor(data[k], device=device) for k in ("mean", "std")]
    loss_sum, count = 0., 0
    for i, (x, y, mask, time, origins) in enumerate(batches):
        if max_batches is not None and i >= max_batches:
            break
        y, mask = y.to(device), mask.to(device)
        output = model(x.to(device), time.to(device))
        if not torch.isfinite(output).all():
            raise FloatingPointError("NONFINITE_EVALUATION_OUTPUT")
        loss = masked_loss(output, y, mask)
        n = int(mask.sum())
        if loss is not None:
            loss_sum += float(loss) * n
            count += n
        prediction = (output * std + mean).clamp(min=0).cpu().numpy()
        truth = data["targets"][origins.numpy()[:, None] + np.arange(1, output.shape[1] + 1)]
        metrics.update(prediction, truth, mask.cpu().numpy())
    return {"normalized_masked_mae": loss_sum / count if count else None,
            "horizons_minutes": metrics.result(CLASSES)}


def monitor_score(result):
    values = [v["total_vehicles"]["mae"] for v in result["horizons_minutes"].values()]
    if any(v is None for v in values):
        raise ValueError("NO_OBSERVED_VALIDATION_TARGETS_AT_REQUESTED_HORIZONS")
    return float(np.mean(values))


def backup_run(output, destination, identity):
    if not destination:
        return
    dest = Path(destination) / identity
    if dest.resolve() == Path(output).resolve():
        raise ValueError("BACKUP_MUST_DIFFER_FROM_RUN")
    dest.mkdir(parents=True, exist_ok=True)
    if (dest / "best.pt").exists():
        shutil.copyfile(dest / "best.pt", dest / "previous-best.pt")
    for name in ("best.pt", "last.pt", "run.json", "history.csv", "status.json", "test_metrics.json"):
        src = Path(output) / name
        if src.exists():
            tmp = dest / (name + ".partial")
            shutil.copyfile(src, tmp)
            if sha256(src) != sha256(tmp):
                raise IOError("BACKUP_CHECKSUM_MISMATCH")
            tmp.replace(dest / name)
