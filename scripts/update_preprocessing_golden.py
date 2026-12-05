"""Regenerate golden fixtures from an explicit original training preprocessing.py."""

import argparse
import importlib.util
import json
from pathlib import Path

import numpy as np

parser = argparse.ArgumentParser()
parser.add_argument("--reference", type=Path, required=True)
args = parser.parse_args()
spec = importlib.util.spec_from_file_location("original_preprocessing", args.reference)
reference = importlib.util.module_from_spec(spec)
spec.loader.exec_module(reference)
rng = np.random.default_rng(42)
clock = np.arange(720, dtype=np.int64) * 60 + 1796400000
observed = rng.poisson(np.asarray([8, 1, 4, 2]), size=(720, 2, 4)).astype(float)
observed[::7, 0] = np.nan
observed[::11, 1] = np.nan
observed[500:560, 0] = np.nan
observed[630:700, 1] = np.nan
eligible = np.isfinite(observed).all(axis=2)
eligible[::13] = False  # finite observations still enter inputs when target quality is low
mean, std = reference.training_scaler(observed, eligible, 420)
expected, parameters = np.empty_like(observed), {}
for j, node in enumerate(("a", "b")):
    expected[:, j], age, method, params = reference.repair_causal(observed[:, j], eligible[:, j], clock, 420)
    profile, _ = reference.fit_seasonal(observed[:, j], eligible[:, j], clock, 420)
    good = eligible[:, j].copy()
    good[420:] = False
    params["initial_variance"] = np.maximum(np.var((observed[:, j] - profile)[good], axis=0), .1).tolist()
    parameters[node] = params
root = Path(__file__).resolve().parents[1] / "tests" / "fixtures"
root.mkdir(parents=True, exist_ok=True)
(root / "preprocessing.json").write_text(json.dumps(parameters))
np.savez_compressed(root / "preprocessing.npz", observed=observed, clock=clock,
                    mean=mean, std=std, expected=((expected - mean) / std).astype(np.float32))
