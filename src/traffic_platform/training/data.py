"""Lazy windows: every forecast target belongs wholly to its assigned time split."""

from pathlib import Path

import numpy as np
import torch
from torch.utils.data import Dataset

from ..models.dstfgcn import calendar_index
from .common import CLASSES, fingerprint, read_json, sha256


def load_dataset(directory, verify=True):
    directory = Path(directory)
    meta = read_json(directory / "metadata.json")
    if verify:
        if fingerprint({k: v for k, v in meta.items() if k != "dataset_id"}) != meta["dataset_id"]:
            raise ValueError("DATASET_METADATA_FINGERPRINT_MISMATCH")
        for name, info in meta["files"].items():
            if Path(name).name != name:
                raise ValueError("UNSAFE_DATASET_FILENAME")
            if sha256(directory / name) != info["sha256"]:
                raise ValueError("DATASET_CHECKSUM_MISMATCH: " + name)
    with np.load(directory / "dataset.npz", allow_pickle=False) as store:
        data = {k: store[k] for k in store.files}
    if data["node_ids"].tolist() != meta["node_ids"]:
        raise ValueError("NODE_ORDER_MISMATCH")
    if not np.isfinite(data["inputs"]).all():
        raise ValueError("NONFINITE_INPUTS")
    t, n, c = data["inputs"].shape
    if c != 4 or meta["shape"] != [t, n, c] or meta["class_order"] != CLASSES:
        raise ValueError("DATASET_SHAPE_OR_CLASS_MISMATCH")
    if len(set(meta["node_ids"])) != n or data["adjacency"].shape != (n, n):
        raise ValueError("INVALID_NODE_OR_GRAPH_SHAPE")
    for key in ("target_mask", "observed_mask", "missing_age_minutes"):
        if data[key].shape != (t, n):
            raise ValueError("INVALID_MASK_OR_AGE_SHAPE")
    if data["target_mask"].dtype != bool or data["observed_mask"].dtype != bool:
        raise ValueError("INVALID_MASK_DTYPE")
    if (data["target_mask"] & ~data["observed_mask"]).any():
        raise ValueError("IMPUTED_TARGETS_FORBIDDEN")
    if data["targets"].shape != (t, n, c) or not np.isfinite(data["targets"][data["target_mask"]]).all():
        raise ValueError("INVALID_OBSERVED_TARGETS")
    if data["clock"].shape != (t,) or not np.all(np.diff(data["clock"]) == 60):
        raise ValueError("INVALID_MINUTE_CLOCK")
    calendar_index(data["clock"])
    for key in ("mean", "std"):
        if data[key].shape != (n, c) or not np.isfinite(data[key]).all():
            raise ValueError("INVALID_SCALER")
    if (data["std"] <= 0).any() or meta["time_step_seconds"] != 60:
        raise ValueError("INVALID_SCALER_OR_STEP")
    previous = 0
    for name in ("train", "validation", "test"):
        start, stop = meta["splits"][name]
        if start != previous or stop <= start or stop > t:
            raise ValueError("INVALID_CHRONOLOGICAL_SPLITS")
        previous = stop
    if previous != t:
        raise ValueError("SPLITS_DO_NOT_COVER_DATA")
    return data, meta


def window_origins(mask, split, history, horizon):
    start, stop = split
    origins = np.arange(max(history - 1, start - 1), stop - horizon, dtype=np.int64)
    eligible = mask.sum(axis=1)
    prefix = np.r_[0, np.cumsum(eligible)]
    if len(origins):
        origins = origins[(prefix[origins + horizon + 1] - prefix[origins + 1]) > 0]
    return origins


class Windows(Dataset):
    def __init__(self, data, meta, split, history=60, horizon=60, quality_features=False):
        self.data, self.history, self.horizon, self.quality_features = (
            data,
            history,
            horizon,
            quality_features,
        )
        self.origins = window_origins(data["target_mask"], meta["splits"][split], history, horizon)
        if not len(self.origins):
            raise ValueError("NO_SCOREABLE_WINDOWS: " + split)

    def __len__(self):
        return len(self.origins)

    def __getitem__(self, index):
        origin = int(self.origins[index])
        x = self.data["inputs"][origin - self.history + 1 : origin + 1]
        if self.quality_features:
            mask = self.data["observed_mask"][origin - self.history + 1 : origin + 1, :, None]
            age = np.log1p(
                self.data["missing_age_minutes"][origin - self.history + 1 : origin + 1, :, None]
            ) / np.log(1441)
            x = np.concatenate([x, mask, age], axis=-1)
        future = slice(origin + 1, origin + self.horizon + 1)
        target = self.data["targets"][future]
        mask = np.broadcast_to(self.data["target_mask"][future, :, None], target.shape).copy()
        y = np.where(mask, (target - self.data["mean"]) / self.data["std"], 0).astype(np.float32)
        return (
            torch.from_numpy(np.ascontiguousarray(x.transpose(2, 0, 1), dtype=np.float32)),
            torch.from_numpy(y),
            torch.from_numpy(mask),
            int(calendar_index(self.data["clock"][origin])),
            origin,
        )
