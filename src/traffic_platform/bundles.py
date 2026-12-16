"""Export self-contained, checksummed inference bundles from the existing trainers."""

import hashlib
import json
from pathlib import Path

import numpy as np

from .contracts import CLASSES, canonical, digest, utc
from .preprocessing import CausalPreprocessor
from .sources import sha256_file


def construct(kind, adjacency, kwargs):
    if kind == "mtgnn":
        from .models.mtgnn import MTGNN
        return MTGNN(adjacency, **kwargs)
    if kind == "dstfgcn":
        from .models.dstfgcn import DSTFGCN
        return DSTFGCN(adjacency, **kwargs)
    if kind == "stgcn":
        from .models.stgcn import STGCN
        return STGCN(adjacency, **kwargs)
    if kind == "dcrnn":
        from .models.dcrnn import DCRNN
        return DCRNN(adjacency, **kwargs)
    if kind == "graphwavenet":
        from .models.graphwavenet import GraphWaveNet
        return GraphWaveNet(adjacency, **kwargs)
    raise ValueError("UNKNOWN_FORECAST_MODEL")


def model_kwargs(kind, config):
    common = {"history": config["history"], "horizon": config["horizon"], "classes": 4,
              "incoming": 4 + (2 if config["quality_features"] else 0)}
    keys = {
        "mtgnn": ["learned_graph", "graph_depth", "subgraph_size", "node_dim", "dilation_exponential",
                  "conv_channels", "residual_channels", "skip_channels", "end_channels", "layers",
                  "propagation_alpha", "tanh_alpha", "layer_norm_affine", "dropout"],
        "dstfgcn": ["hidden", "layers", "embedding_dim", "temporal_dims", "calendar_slots",
                    "skip_channels", "dropout"],
        "stgcn": ["temporal_kernel", "graph_order", "blocks", "dropout"],
        "dcrnn": ["hidden", "layers", "diffusion_order"],
        "graphwavenet": ["residual_channels", "dilation_channels", "skip_channels", "end_channels",
                         "blocks", "layers", "kernel_size", "graph_order", "dropout", "adaptive",
                         "fixed_supports", "embedding_dim"],
    }[kind]
    return {**common, **{k: config[k] for k in keys}}


def export_bundle(dataset, checkpoint, kind, detector_id, output, bootstrap_at=None, allow_smoke=False):
    import torch
    dataset, output = Path(dataset), Path(output)
    if output.exists() and any(output.iterdir()):
        raise ValueError("BUNDLE_OUTPUT_MUST_BE_EMPTY")
    metadata = json.loads((dataset / "metadata.json").read_text())
    for name, info in metadata["files"].items():
        if sha256_file(dataset / name) != info["sha256"]:
            raise ValueError("TRAINING_DATA_CHECKSUM_MISMATCH: " + name)
    with np.load(dataset / "dataset.npz", allow_pickle=False) as archive:
        data = {k: archive[k] for k in archive.files}
    saved = torch.load(checkpoint, map_location="cpu", weights_only=True)
    config = saved["config"]
    if config.get("model", "stgcn") != kind or config.get("dataset_id") != metadata["dataset_id"]:
        raise ValueError("CHECKPOINT_KIND_OR_DATASET_MISMATCH")
    if config.get("mode") != "full" and not allow_smoke:
        raise ValueError("SMOKE_OR_UNLABELLED_CHECKPOINT_CANNOT_BE_DEPLOYED")
    node_ids = data["node_ids"].tolist()
    if len(set(node_ids)) != len(node_ids) or node_ids != metadata["node_ids"]:
        raise ValueError("NODE_ORDER_MISMATCH")
    adjacency = data["adjacency"] if config["graph"] == "knn4" else np.eye(len(node_ids))
    kwargs = model_kwargs(kind, config)
    model = construct(kind, adjacency, kwargs)
    model.load_state_dict(saved["model"], strict=True)
    model.eval()
    parameters = json.loads((dataset / "preprocessing_parameters.json").read_text())
    train_stop = int(metadata["splits"]["train"][1])
    # Recover the original filter's initial covariance; this was not in the old JSON export.
    for j, node in enumerate(node_ids):
        bins = np.asarray(parameters[node]["profile_bins"], np.float64)
        clock = data["clock"][:train_stop].astype(np.int64) + 7 * 3600 - 30
        day = (((clock // 86400 + 3) % 7) >= 5).astype(int)
        coordinates = (clock % 86400) / 900 - .5
        lo = np.floor(coordinates).astype(int)
        fraction = (coordinates - lo)[:, None]
        profile = (1 - fraction) * bins[day, lo % 96] + fraction * bins[day, (lo + 1) % 96]
        good = data["target_mask"][:train_stop, j]
        variance = np.maximum(np.var((data["targets"][:train_stop, j] - profile)[good], axis=0), .1)
        parameters[node]["initial_variance"] = variance.tolist()
    stop = len(data["clock"]) - 1
    if bootstrap_at:
        cutoff = int(utc(bootstrap_at).timestamp())
        matches = np.flatnonzero(data["clock"] == cutoff)
        if not len(matches):
            raise ValueError("BOOTSTRAP_TIMESTAMP_NOT_IN_DATASET")
        stop = int(matches[0])
    if stop + 1 < config["history"]:
        raise ValueError("INSUFFICIENT_BOOTSTRAP_HISTORY")
    processor = CausalPreprocessor(node_ids, data["mean"], data["std"], parameters)
    window, qualities = [], []
    for i in range(stop + 1):
        x, quality = processor.step(int(data["clock"][i]), data["targets"][i])
        window.append(x)
        qualities.append(quality)
        if len(window) > config["history"]:
            window.pop(0)
            qualities.pop(0)
    if not np.allclose(np.stack(window), data["inputs"][stop-config["history"]+1:stop+1], atol=1e-4):
        raise ValueError("ONLINE_OFFLINE_PREPROCESSING_PARITY_FAILED")
    output.mkdir(parents=True, exist_ok=True)
    np.savez_compressed(output / "arrays.npz", adjacency=adjacency, mean=data["mean"], std=data["std"])
    torch.save({"model": saved["model"]}, output / "model.pt")
    (output / "parameters.json").write_text(canonical(parameters))
    bootstrap = {"filter": processor.snapshot(), "window": [v.tolist() for v in window],
                 "quality": [v.tolist() for v in qualities], "clock": int(data["clock"][stop])}
    (output / "bootstrap.json").write_text(canonical(bootstrap))
    files = {name: sha256_file(output / name)
             for name in ("arrays.npz", "model.pt", "parameters.json", "bootstrap.json")}
    graph_id = digest([node_ids, np.asarray(adjacency).tolist()])
    model_root = Path(__file__).parent / "models"
    model_sources = list(model_root.glob("*.py"))
    if kind == "mtgnn":
        model_sources.extend((model_root / "mtgnn_vendor").glob("*.py"))
    source_hashes = {p.relative_to(model_root).as_posix(): sha256_file(p) for p in model_sources}
    manifest = {
        "schema_version": 1, "kind": kind, "node_ids": node_ids, "class_order": CLASSES,
        "graph_id": graph_id, "detector_id": detector_id, "kwargs": kwargs,
        "quality_features": config["quality_features"], "dataset_id": metadata["dataset_id"],
        "bootstrap_clock": bootstrap["clock"], "files": files, "source_hashes": source_hashes,
        "fixture": config.get("mode") != "full",
    }
    if kind == "mtgnn":
        manifest["reference_graph_role"] = "cohort_prior_only" if config["learned_graph"] else "fixed_support"
        manifest["active_graph"] = "learned_directed" if config["learned_graph"] else "fixed_walking"
    manifest["model_id"] = digest(manifest)
    (output / "bundle.json").write_text(json.dumps(manifest, indent=2))
    return manifest


class Bundle:
    def __init__(self, directory, device="cpu", allow_fixture=False):
        import torch
        self.directory = Path(directory)
        self.manifest = json.loads((self.directory / "bundle.json").read_text())
        m = self.manifest
        if m["schema_version"] != 1 or digest({k: v for k, v in m.items() if k != "model_id"}) != m["model_id"]:
            raise ValueError("BUNDLE_MANIFEST_CHECKSUM_MISMATCH")
        if m["fixture"] and not allow_fixture:
            raise ValueError("FIXTURE_BUNDLE_REQUIRES_EXPLICIT_ALLOW_FIXTURE")
        for name, checksum in m["files"].items():
            if Path(name).name != name or sha256_file(self.directory / name) != checksum:
                raise ValueError("BUNDLE_ARTIFACT_CHECKSUM_MISMATCH")
        for name, checksum in m["source_hashes"].items():
            relative = Path(name)
            root = Path(__file__).parent / "models"
            if (relative.is_absolute() or ".." in relative.parts or relative.suffix != ".py"
                    or not (root / relative).resolve().is_relative_to(root.resolve())
                    or sha256_file(root / relative) != checksum):
                raise ValueError("MODEL_IMPLEMENTATION_CHANGED_REEXPORT_BUNDLE")
        with np.load(self.directory / "arrays.npz", allow_pickle=False) as archive:
            self.arrays = {k: archive[k] for k in archive.files}
        if digest([m["node_ids"], self.arrays["adjacency"].tolist()]) != m["graph_id"]:
            raise ValueError("BUNDLE_GRAPH_MISMATCH")
        if m["class_order"] != CLASSES or len(m["node_ids"]) != len(set(m["node_ids"])):
            raise ValueError("BUNDLE_NODE_OR_CLASS_ORDER_INVALID")
        self.parameters = json.loads((self.directory / "parameters.json").read_text())
        self.bootstrap = json.loads((self.directory / "bootstrap.json").read_text())
        self.device = device
        self.model = construct(m["kind"], self.arrays["adjacency"], m["kwargs"]).to(device)
        self.model.load_state_dict(torch.load(self.directory / "model.pt", map_location=device,
                                              weights_only=True)["model"], strict=True)
        self.model.eval()

    def preprocessor(self, state=None):
        return CausalPreprocessor(self.manifest["node_ids"], self.arrays["mean"], self.arrays["std"],
                                  self.parameters, state or self.bootstrap["filter"])

    def predict(self, window, quality, origin=None):
        import torch
        window = np.asarray(window, np.float32)
        quality = np.asarray(quality, np.float32)
        if window.shape != (self.manifest["kwargs"]["history"], len(self.manifest["node_ids"]), 4):
            raise ValueError("FORECAST_INPUT_NODE_OR_HISTORY_MISMATCH")
        if self.manifest["quality_features"]:
            window = np.concatenate([window, quality], axis=-1)
        x = np.ascontiguousarray(window.transpose(2, 0, 1)[None])
        if not np.isfinite(x).all():
            raise ValueError("NONFINITE_FORECAST_INPUT")
        with torch.inference_mode():
            tensor = torch.from_numpy(x).to(self.device)
            if self.manifest["kind"] == "dstfgcn":
                from .models.dstfgcn import calendar_index
                if origin is None:
                    raise ValueError("DSTFGCN_REQUIRES_FORECAST_ORIGIN")
                time_index = torch.as_tensor(calendar_index(np.asarray([origin])), device=self.device)
                normalized = self.model(tensor, time_index).cpu().numpy()[0]
            else:
                normalized = self.model(tensor).cpu().numpy()[0]
        counts = np.maximum(0, normalized * self.arrays["std"] + self.arrays["mean"])
        if not np.isfinite(counts).all():
            raise ValueError("NONFINITE_MODEL_OUTPUT")
        return counts, hashlib.sha256(x.tobytes()).hexdigest(), x
