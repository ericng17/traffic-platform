"""Contract, graph, chronology and recovery checks for the added experiment."""

from datetime import datetime, timezone
from pathlib import Path
import shutil
import zipfile

import numpy as np
import pytest
import yaml

torch = pytest.importorskip("torch")

from traffic_platform.bundles import Bundle, export_bundle  # noqa: E402
from traffic_platform.fixtures import make_fixture  # noqa: E402
from traffic_platform.models.dstfgcn import DSTFGCN, calendar_index, diffusion_support  # noqa: E402
from traffic_platform.training.common import CLASSES, fingerprint, read_json, sha256, write_json  # noqa: E402
from traffic_platform.training.data import Windows, load_dataset  # noqa: E402
from traffic_platform.training.dstfgcn import main  # noqa: E402
from traffic_platform.training.engine import masked_loss  # noqa: E402
from traffic_platform.training.metrics import Metrics  # noqa: E402


@pytest.fixture
def experiment(tmp_path):
    directory = tmp_path / "dataset"
    directory.mkdir()
    rng = np.random.default_rng(13)
    t, n = 240, 3
    targets = rng.integers(0, 5, (t, n, 4)).astype(np.float32)
    mask = np.ones((t, n), bool)
    mask[80:90, 0] = False
    targets[~mask] = np.nan
    adjacency = np.array([[0, 1, 0], [1, 0, 1], [0, 1, 0]], np.float32)
    nodes = [f"camera-{i}" for i in range(n)]
    np.savez_compressed(directory / "dataset.npz", inputs=np.nan_to_num(targets) - 2,
                        targets=targets, target_mask=mask, observed_mask=mask,
                        missing_age_minutes=(~mask).astype(np.int32), mean=np.full((n, 4), 2, np.float32),
                        std=np.ones((n, 4), np.float32), clock=1800000000 + np.arange(t, dtype=np.int64) * 60,
                        node_ids=np.asarray(nodes), adjacency=adjacency)
    write_json(directory / "node_order.json", nodes)
    write_json(directory / "preprocessing_parameters.json", {})
    meta = {"node_ids": nodes, "shape": [t, n, 4], "class_order": CLASSES, "time_step_seconds": 60,
            "splits": {"train": [0, 144], "validation": [144, 192], "test": [192, 240]},
            "files": {name: {"sha256": sha256(directory / name)} for name in (
                "dataset.npz", "node_order.json", "preprocessing_parameters.json")}}
    meta["dataset_id"] = fingerprint(meta)
    write_json(directory / "metadata.json", meta)
    root = Path(__file__).resolve().parents[1]
    config = yaml.safe_load((root / "config/experiments/dstfgcn-28.yaml").read_text())
    config.update(dataset_id=meta["dataset_id"], graph_id=fingerprint([nodes, adjacency.tolist()]),
                  expected_nodes=3, history=6, horizon=3, report_horizons=[1, 2, 3], hidden=4,
                  layers=1, embedding_dim=2, temporal_dims=[2]*4, skip_channels=8, epochs=2, batch_size=8)
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(config))
    return directory, path


def command(experiment, *args):
    data, config = experiment
    main([args[0], "--data", str(data), "--config", str(config), *map(str, args[1:])])


def checkpoint(path):
    return torch.load(path, map_location="cpu", weights_only=True)


def test_calendar_real_local_minute_and_week_boundary():
    end = int(datetime(2026, 12, 13, 17, 0, tzinfo=timezone.utc).timestamp())  # Monday 00:00 VN
    assert calendar_index(np.array([end, end + 60])).tolist() == [10079, 0]
    with pytest.raises(ValueError, match="INTEGER_UTC_MINUTE"):
        calendar_index(np.array([float(end)]))
    with pytest.raises(ValueError, match="INTEGER_UTC_MINUTE"):
        calendar_index(np.array([end + 1]))


def test_28_camera_shape_graphs_and_gradients():
    torch.set_num_threads(2)
    torch.manual_seed(42)
    a = np.eye(28, dtype=np.float32)
    model = DSTFGCN(a, hidden=4, layers=2, embedding_dim=2, temporal_dims=[2]*4,
                    skip_channels=8, dropout=0)
    x = torch.randn(2, 4, 60, 28, requires_grad=True)
    time = torch.tensor([0, 10079])
    result = model(x, time)
    assert result.shape == (2, 60, 28, 4)
    result.square().mean().backward()
    assert torch.isfinite(x.grad).all()
    assert all(p.grad is not None and torch.isfinite(p.grad).all() for p in model.parameters())
    model.eval()
    graphs = model.graph_diagnostics(x.detach(), time)
    for key in ("shared_first_spatial", "shared_first_temporal", "diffusion_support"):
        v = graphs[key]
        assert (v >= 0).all()
        torch.testing.assert_close(v.sum(dim=-1), torch.ones_like(v.sum(dim=-1)))
    changed = model.graph_diagnostics(x.detach() + 1, time)
    assert not torch.equal(graphs["shared_first_spatial"], changed["shared_first_spatial"])
    with pytest.raises(ValueError, match="CALENDAR_INDEX_OUT"):
        model(x.detach(), torch.tensor([0, 10080]))


def test_fixed_graph_diffusion_uses_row_normalized_self_loops():
    a = np.array([[0, 2, 0], [2, 0, 1], [0, 1, 0]], np.float32)
    expected = a + np.eye(3, dtype=np.float32)
    expected /= expected.sum(axis=1, keepdims=True)
    np.testing.assert_array_equal(diffusion_support(a), expected)
    model = DSTFGCN(a, history=6, horizon=3, hidden=4, layers=1, skip_channels=8,
                    temporal_dims=[2]*4, embedding_dim=2, dropout=0).eval()
    x, time = torch.randn(2, 4, 6, 3), torch.tensor([0, 1])
    before = model(x, time)
    model.support.copy_(torch.eye(3))
    assert not torch.equal(before, model(x, time))
    with pytest.raises(ValueError, match="INVALID_ADJACENCY"):
        diffusion_support(-a)


def test_windows_preserve_chronology_masks_and_truth(experiment):
    data, meta = load_dataset(experiment[0])
    train = Windows(data, meta, "train", history=6, horizon=3)
    validation = Windows(data, meta, "validation", history=6, horizon=3)
    assert train.origins[-1] + 3 < 144
    assert validation.origins[0] + 1 == 144
    x, y, mask, time, origin = validation[0]
    assert x.shape == (4, 6, 3) and y.shape == mask.shape == (3, 3, 4)
    assert time == calendar_index(data["clock"][origin])
    missing = Windows(data, meta, "train", 6, 3)
    index = int(np.flatnonzero(missing.origins == 79)[0])
    assert not missing[index][2][:, 0].any()  # no imputed label
    (experiment[0] / "dataset.npz").write_bytes(b"tampered")
    with pytest.raises(ValueError, match="CHECKSUM_MISMATCH"):
        load_dataset(experiment[0])


def test_real_zeros_remain_in_metrics_and_missing_loss_is_skipped():
    truth = np.zeros((1, 1, 1, 4), np.float32)
    mask = np.ones_like(truth, bool)
    meter = Metrics([1])
    meter.update(np.ones_like(truth), truth, mask)
    total = meter.result(CLASSES)["1"]["total_vehicles"]
    assert total["mae"] == 4 and total["real_zero_targets"] == 1 and total["mape_n"] == 0
    assert total["wape_percent"] is None
    assert masked_loss(torch.ones(2), torch.zeros(2), torch.zeros(2, dtype=torch.bool)) is None


def test_resume_matches_continuous_and_rejects_config_changes(experiment, tmp_path):
    full, interrupted, resumed = [tmp_path / name for name in ("full", "interrupted", "resumed")]
    base = ("--device", "cpu", "--smoke", "--epochs", 2)
    command(experiment, "train", *base, "--output", full)
    command(experiment, "train", *base, "--output", interrupted, "--stop-after-epochs", 1,
            "--backup-dir", tmp_path / "backup")
    identity = read_json(interrupted / "run.json")["experiment_id"]
    backup = tmp_path / "backup" / identity
    assert sha256(backup / "last.pt") == sha256(interrupted / "last.pt")
    command(experiment, "train", *base, "--output", resumed, "--resume", backup / "last.pt")
    a, b = checkpoint(full / "last.pt"), checkpoint(resumed / "last.pt")
    assert a["global_step"] == b["global_step"] == 4
    for key in a["model"]:
        assert torch.equal(a["model"][key], b["model"][key]), key
    assert len(b["history"]) == 2
    assert read_json(resumed / "status.json")["test_evaluated"] is False
    before = sha256(resumed / "last.pt")
    with pytest.raises(ValueError, match="CONFIG_CHANGED"):
        command(experiment, "train", *base, "--seed", 123, "--output", resumed,
                "--resume", resumed / "last.pt")
    assert sha256(resumed / "last.pt") == before


def test_test_gate_incomplete_smoke_and_cached_completed(experiment, tmp_path):
    run = tmp_path / "run"
    command(experiment, "train", "--device", "cpu", "--allow-cpu-full", "--output", run,
            "--stop-after-epochs", 1)
    args = ["evaluate", "--data", str(experiment[0]), "--run", str(run), "--device", "cpu"]
    with pytest.raises(ValueError, match="TRAINING_INCOMPLETE"):
        main(args)
    command(experiment, "train", "--device", "cpu", "--allow-cpu-full", "--output", run,
            "--resume", run / "last.pt")
    main(args)
    first = (run / "test_metrics.json").read_bytes()
    main(args)
    assert (run / "test_metrics.json").read_bytes() == first
    assert read_json(run / "status.json")["test_evaluated"] is True
    with pytest.raises(ValueError, match="SMOKE_CANNOT"):
        command(experiment, "train", "--device", "cpu", "--smoke", "--evaluate-test",
                "--output", tmp_path / "smoke")
    with pytest.raises(ValueError, match="REQUIRES_GPU"):
        command(experiment, "train", "--device", "cpu", "--output", tmp_path / "cpu-full")


def test_preflight_uses_train_data_and_cuda_failure_is_explicit(experiment, tmp_path):
    report = tmp_path / "cpu.json"
    command(experiment, "preflight", "--device", "cpu", "--steps", 1, "--output", report)
    result = read_json(report)
    assert result["passed"] and result["output_shape"] == [8, 3, 3, 4]
    assert not result["gpu_checked"] and not result["test_evaluated"]
    if not torch.cuda.is_available():
        with pytest.raises(ValueError, match="CUDA_UNAVAILABLE"):
            command(experiment, "preflight", "--device", "cuda", "--output", tmp_path / "cuda.json")
        assert not (tmp_path / "cuda.json").exists()


def test_package_is_allowlisted_and_detects_tampering(experiment, tmp_path):
    prepared, package, unpacked = tmp_path / "prepared", tmp_path / "gpu.zip", tmp_path / "unpacked"
    command(experiment, "prepare", "--output", prepared)
    command(experiment, "prepare", "--output", prepared)  # idempotent
    (prepared / ".env").write_text("THIS_MUST_NOT_BE_PACKAGED=1")
    main(["package", "--prepared", str(prepared), "--output", str(package)])
    with zipfile.ZipFile(package) as z:
        assert not any(".env" in name or name.endswith(".pt") for name in z.namelist())
        z.extractall(unpacked)
    # Verify data/file checks in this test; standalone source import is exercised separately.
    from traffic_platform.training.packaging import verify_files
    manifest = read_json(unpacked / "PACKAGE_MANIFEST.json")
    verify_files(unpacked, manifest["files"])
    (unpacked / "dataset/dataset.npz").write_bytes(b"bad")
    with pytest.raises(ValueError, match="PACKAGE_CHECKSUM"):
        verify_files(unpacked, manifest["files"])


def test_dstfgcn_bundle_requires_origin_and_refuses_smoke_deployment(tmp_path):
    make_fixture(tmp_path, nodes=28, kind="dstfgcn", clock=1800000000)
    with pytest.raises(ValueError, match="CANNOT_BE_DEPLOYED"):
        export_bundle(tmp_path / "dataset", tmp_path / "fixture.pt", "dstfgcn", "fixture", tmp_path / "deny")
    bundle = Bundle(tmp_path / "bundle", allow_fixture=True)
    state = bundle.bootstrap
    with pytest.raises(ValueError, match="REQUIRES_FORECAST_ORIGIN"):
        bundle.predict(state["window"], state["quality"])
    counts, _, tensor = bundle.predict(state["window"], state["quality"], origin=state["clock"])
    assert counts.shape == (3, 28, 4) and np.isfinite(counts).all()
    with torch.no_grad():
        time = torch.tensor([int(calendar_index(np.int64(state["clock"])))])
        reference = bundle.model(torch.from_numpy(tensor), time).numpy()[0]
    np.testing.assert_allclose(counts, np.maximum(0, reference * bundle.arrays["std"] + bundle.arrays["mean"]))


def test_resume_recovers_previous_best_after_partial_epoch_commit(experiment, tmp_path):
    run = tmp_path / "recover"
    command(experiment, "train", "--device", "cpu", "--smoke", "--epochs", 2,
            "--output", run, "--stop-after-epochs", 1)
    shutil.copyfile(run / "best.pt", run / "previous-best.pt")
    corrupted = checkpoint(run / "best.pt")
    corrupted["next_epoch"] = 777
    torch.save(corrupted, run / "best.pt")
    command(experiment, "train", "--device", "cpu", "--smoke", "--epochs", 2,
            "--output", run, "--resume", run / "last.pt")
    last = checkpoint(run / "last.pt")
    assert last["next_epoch"] == 2 and sha256(run / "best.pt") == last["best_sha256"]
