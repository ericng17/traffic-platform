"""Small explicitly labelled fixtures, never substitutes for the user's model artifacts."""

import hashlib
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
from PIL import Image

from .bundles import construct, export_bundle
from .contracts import ImageEvent, canonical, digest
from .sources import sha256_file


def make_fixture(directory, nodes=144, kind="stgcn", clock=None):
    import torch
    torch.manual_seed(42)
    torch.set_num_threads(1)
    directory = Path(directory)
    dataset = directory / "dataset"
    dataset.mkdir(parents=True, exist_ok=True)
    end = int(time.time() // 60) * 60 - 60 if clock is None else int(clock)
    node_ids = [f"camera-{i:03d}" for i in range(1, nodes + 1)]
    clock_array = np.arange(end - 239 * 60, end + 1, 60, dtype=np.int64)
    targets = np.broadcast_to(np.asarray([2, 0, 1, 0], np.float32), (240, nodes, 4)).copy()
    adjacency = np.zeros((nodes, nodes), np.float32)
    for j in range(nodes):
        adjacency[j, (j + 1) % nodes] = adjacency[(j + 1) % nodes, j] = 1
    mean = targets[0]
    std = np.ones((nodes, 4), np.float32)
    np.savez_compressed(dataset / "dataset.npz", targets=targets, inputs=targets - mean,
                        target_mask=np.ones((240, nodes), bool), clock=clock_array,
                        node_ids=np.asarray(node_ids), mean=mean, std=std, adjacency=adjacency)
    parameters = {node: {"rho": [.5] * 4, "q": [.01] * 4, "r": [.1] * 4,
                         "profile_bins": np.broadcast_to(mean[j], (2, 96, 4)).tolist()}
                  for j, node in enumerate(node_ids)}
    (dataset / "preprocessing_parameters.json").write_text(canonical(parameters))
    metadata = {"schema_version": 1, "node_ids": node_ids, "splits": {"train": [0, 168]},
                "files": {name: {"sha256": sha256_file(dataset / name)}
                          for name in ("dataset.npz", "preprocessing_parameters.json")}}
    metadata["dataset_id"] = digest(metadata)
    (dataset / "metadata.json").write_text(canonical(metadata))
    config = {"model": kind, "history": 12, "horizon": 3, "graph": "knn4", "quality_features": False,
              "dataset_id": metadata["dataset_id"], "mode": "smoke"}
    extras = {
        "mtgnn": {"learned_graph": True, "graph_depth": 1, "subgraph_size": min(2, nodes), "node_dim": 4,
                  "dilation_exponential": 1, "conv_channels": 4, "residual_channels": 4, "skip_channels": 8,
                  "end_channels": 8, "layers": 1, "propagation_alpha": .05, "tanh_alpha": 3.,
                  "layer_norm_affine": True, "dropout": 0.0},
        "dstfgcn": {"hidden": 4, "layers": 1, "embedding_dim": 2, "temporal_dims": [2, 2, 2, 2],
                    "calendar_slots": 10080, "skip_channels": 8, "dropout": 0.0},
        "stgcn": {"temporal_kernel": 2, "graph_order": 2, "blocks": [[4, 8], [4, 8]], "dropout": 0.0},
        "dcrnn": {"hidden": 4, "layers": 1, "diffusion_order": 1},
        "graphwavenet": {"residual_channels": 4, "dilation_channels": 4, "skip_channels": 8,
                         "end_channels": 8, "blocks": 2, "layers": 3, "kernel_size": 2,
                         "graph_order": 1, "dropout": 0.0, "adaptive": True,
                         "fixed_supports": True, "embedding_dim": 3},
    }
    config.update(extras[kind])
    from .bundles import model_kwargs
    model = construct(kind, adjacency, model_kwargs(kind, config))
    checkpoint = directory / "fixture.pt"
    torch.save({"config": config, "model": model.state_dict()}, checkpoint)
    bundle = export_bundle(dataset, checkpoint, kind, "fixture-v1", directory / "bundle", allow_smoke=True)
    picture = directory / "red.jpg"
    Image.new("RGB", (32, 32), (220, 0, 0)).save(picture)
    checksum = hashlib.sha256(picture.read_bytes()).hexdigest()
    observations = []
    for node in node_ids:
        for second in (10, 30):
            captured = datetime.fromtimestamp(end + second, timezone.utc)
            observations.append(ImageEvent(
                image_id=digest([node, captured.isoformat(), "fixture"]), camera_id=node,
                captured_at=captured, image_uri=str(picture.resolve()), image_sha256=checksum,
            ).model_dump(mode="json"))
    (directory / "ready.jsonl").write_text("".join(canonical(row) + "\n" for row in observations))
    return bundle
