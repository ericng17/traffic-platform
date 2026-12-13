"""Verify adopted P0 artifacts and cohort without contacting or modifying live services."""

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

import numpy as np

from traffic_platform.bundles import Bundle, construct, model_kwargs
from traffic_platform.artifact_recovery import artifact_path, require, validate_manifest
from traffic_platform.contracts import CLASSES, digest
from traffic_platform.roi import ROI
from traffic_platform.sources import sha256_file


def verify(root, manifest_path):
    import torch

    manifest = json.loads(manifest_path.read_text())
    files = validate_manifest(root, manifest)
    cohort = json.loads((root / manifest["cohort_manifest"]).read_text())
    require(digest({k: v for k, v in cohort.items() if k != "cohort_id"}) == cohort["cohort_id"],
            "COHORT_ID_MISMATCH")
    for record in files:
        path = artifact_path(root, record["path"])
        require(path.stat().st_size == record["bytes"], "ARTIFACT_SIZE_MISMATCH: " + record["path"])
        require(sha256_file(path) == record["sha256"], "ARTIFACT_SHA256_MISMATCH: " + record["path"])

    dataset = root / next(f["path"] for f in manifest["dataset"]["files"]
                          if f["path"].endswith("dataset.npz"))
    nodes = cohort["node_ids"]
    require(len(nodes) == len(set(nodes)) == cohort["camera_count"] == 28, "COHORT_CAMERA_COUNT_MISMATCH")
    require([c["camera_id"] for c in cohort["cameras"]] == nodes, "COHORT_NODE_ORDER_MISMATCH")
    metadata = json.loads((dataset.parent / "metadata.json").read_text())
    require(metadata["dataset_id"] == cohort["dataset_id"] == manifest["dataset"]["dataset_id"],
            "DATASET_ID_MISMATCH")
    require(metadata["node_ids"] == nodes, "DATASET_METADATA_NODE_ORDER_MISMATCH")
    node_order = dataset.parent / "node_order.json"
    require(sha256_file(node_order) == cohort["node_order_sha256"], "NODE_ORDER_SHA256_MISMATCH")
    require([c["camera_id"] for c in json.loads(node_order.read_text())] == nodes, "DATASET_NODE_ORDER_MISMATCH")
    for name, info in metadata["files"].items():
        require(Path(name).name == name and sha256_file(dataset.parent / name) == info["sha256"],
                "DATASET_METADATA_FILE_MISMATCH")
    with np.load(dataset, allow_pickle=False) as arrays:
        require(arrays["node_ids"].tolist() == nodes, "TENSOR_NODE_ORDER_MISMATCH")
        adjacency = arrays["adjacency"].copy()
        require(digest([nodes, adjacency.tolist()]) == cohort["graph_id"] == manifest["graph"]["graph_id"],
                "GRAPH_ID_MISMATCH")
        require(list(arrays["inputs"].shape) == manifest["dataset"]["shape"], "DATASET_SHAPE_MISMATCH")
        require(np.all(np.diff(arrays["clock"]) == 60), "DATASET_MINUTE_CLOCK_MISMATCH")
    graph = root / next(f["path"] for f in manifest["graph"]["files"] if f["path"].endswith(".npy"))
    # The original graph is float64; the frozen training dataset stores its float32 cast.
    require(np.array_equal(adjacency, np.load(graph, allow_pickle=False).astype(adjacency.dtype)),
            "ADJACENCY_FILE_MISMATCH")
    require(sha256_file(graph) == metadata["graph"]["sha256"], "DATASET_GRAPH_SOURCE_MISMATCH")
    graph_order = root / next(f["path"] for f in manifest["graph"]["files"]
                              if f["path"].endswith("node_order.json"))
    require(graph_order.read_bytes() == node_order.read_bytes(), "GRAPH_NODE_ORDER_MISMATCH")
    roi_path = root / next(f["path"] for f in manifest["detector"]["files"]
                           if f["path"].endswith("roi_approved.json"))
    require(sha256_file(roi_path) == cohort["roi_sha256"], "COHORT_ROI_SHA256_MISMATCH")
    require(set(ROI(json.loads(roi_path.read_text())).cameras) == set(nodes), "ROI_CAMERA_SET_MISMATCH")
    require(cohort["class_order"] == CLASSES, "CLASS_ORDER_MISMATCH")
    detector_config_path = root / manifest["detector"]["config"]
    detector_config = json.loads(detector_config_path.read_text())
    require((detector_config_path.parent / detector_config["roi"]).resolve() == roi_path.resolve(),
            "DETECTOR_ROI_PATH_MISMATCH")
    require(detector_config["roi_sha256"] == cohort["roi_sha256"], "DETECTOR_ROI_SHA256_MISMATCH")
    require(sha256_file(detector_config_path.parent / detector_config["weights"])
            == detector_config["weights_sha256"] == metadata["weights_sha256"], "DETECTOR_WEIGHTS_MISMATCH")
    policy_path = root / next(f["path"] for f in manifest["detector"]["files"]
                               if f["path"].endswith("inference_policy.json"))
    policy = json.loads(policy_path.read_text())
    for key in ("confidence_per_class", "imgsz", "rect", "nms_iou", "max_det"):
        require(detector_config[key] == policy[key], "DETECTOR_POLICY_MISMATCH: " + key)
    require(detector_config["model_class_names"] == [policy["class_names"][str(i)] for i in range(4)]
            and detector_config["model_class_to_output"] == [2, 0, 1, 3], "DETECTOR_CLASS_MAPPING_MISMATCH")

    models = []
    require(sorted(m["kind"] for m in manifest["models"]) == ["dcrnn", "graphwavenet", "stgcn"],
            "BASELINE_REQUIRES_THREE_MODELS")
    for info in manifest["models"]:
        checkpoint = torch.load(root / info["checkpoint"]["path"], map_location="cpu", weights_only=True)
        config = checkpoint["config"]
        require(config["mode"] == "full", "FULL_CHECKPOINT_REQUIRED")
        require(config["dataset_id"] == cohort["dataset_id"], "CHECKPOINT_DATASET_MISMATCH")
        require(config.get("model", "stgcn") == info["kind"], "CHECKPOINT_MODEL_MISMATCH")
        require(checkpoint["best_epoch"] + 1 == info["best_epoch_one_based"], "CHECKPOINT_EPOCH_MISMATCH")
        require(config["graph"] == "knn4", "CHECKPOINT_GRAPH_POLICY_MISMATCH")
        model = construct(info["kind"], adjacency, model_kwargs(info["kind"], config))
        model.load_state_dict(checkpoint["model"], strict=True)
        models.append({"kind": info["kind"], "full_checkpoint_loaded": True,
                       "best_epoch_one_based": info["best_epoch_one_based"]})
    return {"passed": True, "checked_at": datetime.now(timezone.utc).isoformat(),
            "mode": "local_artifact_verification", "cohort_id": cohort["cohort_id"],
            "files_verified": len(files), "camera_count": len(nodes), "models": models,
            "recovery_sources_pinned": len(manifest["recovery_sources"]),
            "gpu_inference_tested": False, "live_e2e_tested": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, default=Path("config/artifacts-28.json"))
    parser.add_argument("--bundle", type=Path, help="Also load a production bundle and run CPU inference")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[2]
    manifest_path = args.manifest if args.manifest.is_absolute() else root / args.manifest
    result = verify(root, manifest_path)
    if args.bundle:
        import torch

        torch.set_num_threads(1)
        bundle = Bundle(args.bundle if args.bundle.is_absolute() else root / args.bundle)
        counts, checksum, _ = bundle.predict(bundle.bootstrap["window"], bundle.bootstrap["quality"])
        require(counts.shape == (60, 28, 4), "BUNDLE_OUTPUT_SHAPE_MISMATCH")
        result["bundle_cpu_smoke"] = {"kind": bundle.manifest["kind"], "model_id": bundle.manifest["model_id"],
                                      "shape": list(counts.shape), "input_sha256": checksum}
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
