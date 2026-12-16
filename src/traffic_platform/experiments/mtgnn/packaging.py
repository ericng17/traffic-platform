"""Checksummed, allowlisted GPU handoff; excludes images, secrets and checkpoints."""

from pathlib import Path
import shutil
import zipfile

import numpy as np

from ...training.common import fingerprint, read_json, sha256, write_json
from ...training.data import load_dataset
from .engine import load_config, source_hashes, validate_config_data

ROOT = Path(__file__).resolve().parents[4]
DATA_FILES = ("dataset.npz", "metadata.json", "node_order.json", "preprocessing_parameters.json")


def file_info(path):
    return {"sha256": sha256(path), "bytes": path.stat().st_size}


def verify_files(root, files):
    for name, info in files.items():
        p = Path(name)
        if p.is_absolute() or ".." in p.parts or (root / p).resolve().is_relative_to(root.resolve()) is False:
            raise ValueError("UNSAFE_PACKAGE_FILENAME")
        if not (root / p).is_file() or file_info(root / p) != info:
            raise ValueError("PACKAGE_CHECKSUM_MISMATCH: " + name)


def prepare(directory, config_path, graph, output, config, data, meta):
    output = Path(output)
    if graph:
        a = np.load(graph, allow_pickle=False)
        if not np.array_equal(a.astype(np.float32), data["adjacency"]):
            raise ValueError("EXTERNAL_GRAPH_OR_NODE_ORDER_MISMATCH")
        if sha256(graph) != meta["graph"]["sha256"]:
            raise ValueError("EXTERNAL_GRAPH_CHECKSUM_MISMATCH")
    identity = fingerprint({"config": config, "dataset": meta["dataset_id"]})
    if output.exists() and any(output.iterdir()):
        existing = read_json(output / "preparation.json")
        if existing["preparation_id"] != identity:
            raise ValueError("PREPARATION_ALREADY_EXISTS_DIFFERENT_CONFIG")
        verify_files(output, existing["files"])
        return existing
    (output / "dataset").mkdir(parents=True, exist_ok=True)
    (output / "config/experiments").mkdir(parents=True, exist_ok=True)
    for name in DATA_FILES:
        shutil.copyfile(Path(directory) / name, output / "dataset" / name)
    shutil.copyfile(config_path, output / "config/experiments/mtgnn-28.yaml")
    np.save(output / "graph.npy", data["adjacency"], allow_pickle=False)
    from .train import datasets
    report = {"preparation_id": identity, "dataset_id": meta["dataset_id"], "graph_id": config["graph_id"],
              "shape": list(data["inputs"].shape), "node_ids": meta["node_ids"],
              "undirected_edges": int(np.count_nonzero(np.triu(data["adjacency"], 1))),
              "windows": {k: len(v) for k, v in datasets(data, meta, config).items()},
              "files": {p.relative_to(output).as_posix(): file_info(p) for p in sorted(output.rglob("*"))
                        if p.is_file()}, "test_evaluated": False}
    write_json(output / "preparation.json", report)
    return report


def package(prepared, output):
    prepared, output = Path(prepared), Path(output)
    report = read_json(prepared / "preparation.json")
    verify_files(prepared, report["files"])
    c = load_config(prepared / "config/experiments/mtgnn-28.yaml")
    data, meta = load_dataset(prepared / "dataset")
    validate_config_data(c, data, meta)
    files = {name: prepared / name for name in report["files"]}
    files["preparation.json"] = prepared / "preparation.json"
    files.update({name: ROOT / name for name in source_hashes()})
    files["src/traffic_platform/__init__.py"] = ROOT / "src/traffic_platform/__init__.py"
    # No models/__init__.py is required: the training package never imports other models.
    for name in ("training/requirements-gpu.txt", "training/mtgnn/run_gpu.sh", "training/mtgnn/README.md",
                 "training/mtgnn/upstream.json", "docs/experiments/MTGNN_28.md", "NOTICE.md",
                 "docs/experiments/mtgnn-reference-parity.json", "scripts/verify_mtgnn_reference.py",
                 "src/traffic_platform/experiments/__init__.py", "src/traffic_platform/models/mtgnn_vendor/LICENSE",
                 "config/experiments/mtgnn-28-fixed.yaml", "training/mtgnn/gpu_workflow.py",
                 "training/ops/train_with_hf_backup.py", "training/mtgnn/requirements-backup.txt"):
        files[name] = ROOT / name
    manifest = {"schema_version": 1, "dataset_id": meta["dataset_id"], "code": source_hashes(),
                "files": {name: file_info(path) for name, path in sorted(files.items())}}
    output.parent.mkdir(parents=True, exist_ok=True)
    manifest_path = output.with_suffix(".manifest.json")
    write_json(manifest_path, manifest)
    temporary = output.with_suffix(".zip.partial")
    with zipfile.ZipFile(temporary, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as archive:
        for name, path in sorted(files.items()):
            archive.writestr(zipfile.ZipInfo(name, date_time=(2026, 1, 1, 0, 0, 0)), path.read_bytes(),
                             compress_type=zipfile.ZIP_DEFLATED)
        archive.writestr("PACKAGE_MANIFEST.json", manifest_path.read_bytes())
    temporary.replace(output)
    with zipfile.ZipFile(output) as archive:
        if archive.testzip() is not None:
            raise IOError("ZIP_CRC_FAILED")
    checksum = sha256(output)
    output.with_suffix(".zip.sha256").write_text(checksum + "  " + output.name + "\n")
    print({"path": str(output), "bytes": output.stat().st_size, "sha256": checksum})


def verify_package(root):
    root = Path(root)
    manifest = read_json(root / "PACKAGE_MANIFEST.json")
    verify_files(root, manifest["files"])
    if source_hashes() != manifest["code"]:
        raise ValueError("PACKAGE_SOURCE_MISMATCH")
    report = read_json(root / "preparation.json")
    verify_files(root, report["files"])
    c = load_config(root / "config/experiments/mtgnn-28.yaml")
    data, meta = load_dataset(root / "dataset")
    validate_config_data(c, data, meta)
    if manifest["dataset_id"] != meta["dataset_id"] or not np.array_equal(np.load(root / "graph.npy"), data["adjacency"]):
        raise ValueError("PACKAGE_DATA_OR_GRAPH_MISMATCH")
    return {"verified": True, "dataset_id": meta["dataset_id"], "files": len(manifest["files"])}
