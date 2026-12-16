"""Prepare, validate, train and evaluate MTGNN without running platform services."""

import argparse
import csv
import fcntl
import json
from pathlib import Path
import shutil
import time

import numpy as np
import torch

from ...training.common import fingerprint, read_json, sha256, write_json
from ...training.data import Windows, load_dataset
from .engine import (backup_run, evaluate, initialize, load_config, loader, masked_loss,
                     model_from_config, monitor_score, restore_rng, rng_state, save_checkpoint,
                     source_hashes, validate_config_data)

ROOT = Path(__file__).resolve().parents[4]
DEFAULT_DATA = ROOT / ("dataset" if (ROOT / "dataset").exists() else "artifacts/datasets/yolov8-28cam-1min-v1")
DEFAULT_CONFIG = ROOT / "config/experiments/mtgnn-28.yaml"


def datasets(data, meta, config, names=("train", "validation", "test")):
    return {name: Windows(data, meta, name, config["history"], config["horizon"], config["quality_features"])
            for name in names}


def context(args):
    config = load_config(args.config)
    data, meta = load_dataset(args.data)
    validate_config_data(config, data, meta)
    return config, data, meta


def preflight(args):
    c, data, meta = context(args)
    device = initialize(c["seed"], args.cpu_threads, args.device)
    if args.batch_size is not None:
        if args.batch_size <= 0:
            raise ValueError("BATCH_SIZE_MUST_BE_POSITIVE")
        c["batch_size"] = args.batch_size
    if args.steps <= 0:
        raise ValueError("STEPS_MUST_BE_POSITIVE")
    model = model_from_config(c, data).to(device).train()
    windows = datasets(data, meta, c)
    optimizer = torch.optim.Adam(model.parameters(), lr=c["learning_rate"])
    if device.type == "cuda":
        torch.cuda.reset_peak_memory_stats()
    before = time.perf_counter()
    steps, loss = 0, None
    for x, y, mask, clock, _ in loader(windows["train"], c, True):
        optimizer.zero_grad(set_to_none=True)
        output = model(x.to(device), clock.to(device))
        loss = masked_loss(output, y.to(device), mask.to(device))
        if loss is None:
            continue
        if not torch.isfinite(loss):
            raise FloatingPointError("NONFINITE_PREFLIGHT_LOSS")
        loss.backward()
        torch.nn.utils.clip_grad_norm_(model.parameters(), c["gradient_clip"], error_if_nonfinite=True)
        optimizer.step()
        steps += 1
        if steps >= args.steps:
            break
    if steps < args.steps:
        raise ValueError("INSUFFICIENT_PREFLIGHT_BATCHES")
    if device.type == "cuda":
        torch.cuda.synchronize()
    report = {"passed": True, "device": str(device), "gpu_checked": device.type == "cuda",
              "torch": str(torch.__version__), "cuda": torch.version.cuda,
              "gpu": torch.cuda.get_device_name(0) if device.type == "cuda" else None,
              "parameters": sum(p.numel() for p in model.parameters()), "batch_size": c["batch_size"],
              "steps": steps, "seconds": time.perf_counter() - before,
              "peak_gpu_bytes": torch.cuda.max_memory_allocated() if device.type == "cuda" else None,
              "output_shape": list(output.shape), "finite_loss": float(loss.detach()),
              "dataset_id": meta["dataset_id"], "graph_id": c["graph_id"],
              "windows": {k: len(v) for k, v in windows.items()}, "code": source_hashes(),
              "test_evaluated": False, "full_training_run": False}
    write_json(args.output, report)
    print(json.dumps(report), flush=True)


def rewrite_history(output, rows):
    if rows:
        temp = output / "history.csv.partial"
        with temp.open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
        temp.replace(output / "history.csv")


def score_test(output, data, meta, device, code):
    last = torch.load(output / "last.pt", map_location="cpu", weights_only=True)
    c = last["config"]
    if c["mode"] != "full":
        raise ValueError("SMOKE_CANNOT_SCORE_TEST")
    if last["code"] != code:
        raise ValueError("EVALUATION_SOURCE_CHANGED")
    if last["next_epoch"] < c["epochs"] and last["stale_epochs"] < c["patience"]:
        raise ValueError("TRAINING_INCOMPLETE_CANNOT_SCORE_TEST")
    validate_config_data(c, data, meta)
    checksum = sha256(output / "best.pt")
    if checksum != last["best_sha256"]:
        raise ValueError("BEST_CHECKPOINT_CHECKSUM_MISMATCH")
    target = output / "test_metrics.json"
    if target.exists():
        saved = read_json(target)
        if saved["checkpoint_sha256"] != checksum or saved["experiment_id"] != last["experiment_id"]:
            raise ValueError("TEST_ALREADY_SCORED_DIFFERENT_CHECKPOINT")
        return saved
    best = torch.load(output / "best.pt", map_location="cpu", weights_only=True)
    if best["experiment_id"] != last["experiment_id"]:
        raise ValueError("BEST_CHECKPOINT_MISMATCH")
    model = model_from_config(c, data).to(device)
    model.load_state_dict(best["model"])
    test = datasets(data, meta, c, ("test",))["test"]
    result = {"experiment_id": last["experiment_id"], "checkpoint_sha256": checksum,
              "dataset_id": meta["dataset_id"], "windows": len(test),
              "metrics": evaluate(model, loader(test, c), data, device, c["report_horizons"])}
    write_json(target, result)
    return result


def train_locked(args):
    c, data, meta = context(args)
    if args.smoke and args.evaluate_test:
        raise ValueError("SMOKE_CANNOT_SCORE_TEST")
    if not args.smoke and args.device != "cuda" and not args.allow_cpu_full:
        raise ValueError("FULL_TRAINING_REQUIRES_GPU: use --smoke on CPU")
    c.update(mode="smoke" if args.smoke else "full", max_train_batches=2 if args.smoke else None,
             max_validation_batches=1 if args.smoke else None)
    if args.smoke:
        c.update(epochs=1, batch_size=min(2, c["batch_size"]))
    if args.epochs is not None:
        if args.epochs <= 0:
            raise ValueError("EPOCHS_MUST_BE_POSITIVE")
        c["epochs"] = args.epochs
    if args.seed is not None:
        c["seed"] = args.seed
    device = initialize(c["seed"], args.cpu_threads, args.device)
    code = source_hashes()
    identity = fingerprint({"config": c, "code": code})
    output = args.output
    if (output / "run.json").exists():
        if not args.resume or read_json(output / "run.json")["experiment_id"] != identity:
            raise ValueError("RUN_EXISTS_OR_CONFIG_CHANGED: use matching --resume or fresh output")
        if args.resume.resolve() != (output / "last.pt").resolve():
            raise ValueError("EXISTING_RUN_MUST_RESUME_ITS_LAST_CHECKPOINT")
    elif any(p.name != ".train.lock" for p in output.iterdir()):
        raise ValueError("RUN_OUTPUT_MUST_BE_EMPTY")
    model = model_from_config(c, data).to(device)
    optimizer = torch.optim.Adam(model.parameters(), lr=c["learning_rate"], eps=c["adam_epsilon"],
                                 weight_decay=c["weight_decay"])
    scheduler = torch.optim.lr_scheduler.StepLR(optimizer, step_size=c["lr_step_epochs"], gamma=c["lr_gamma"])
    amp = bool(c["amp"] and device.type == "cuda")
    scaler = torch.amp.GradScaler("cuda", enabled=amp)
    windows = datasets(data, meta, c, ("train", "validation"))
    full_counts = {k: len(v) for k, v in windows.items()}
    if args.smoke:
        origins = windows["validation"].origins
        horizons = np.asarray(c["report_horizons"])
        good = data["target_mask"][origins[:, None] + horizons[None, :]].any(axis=2).all(axis=1)
        eligible = origins[good]
        if not len(eligible):
            raise ValueError("NO_SMOKE_WINDOWS_WITH_OBSERVED_REPORT_HORIZONS")
        indices = np.linspace(0, len(eligible) - 1, min(len(eligible), c["batch_size"]), dtype=int)
        windows["validation"].origins = eligible[indices]
    start, best_score, best_epoch, stale, global_step, rows = 0, float("inf"), -1, 0, 0, []
    if args.resume:
        saved = torch.load(args.resume, map_location="cpu", weights_only=True)
        if saved["experiment_id"] != identity:
            raise ValueError("RESUME_CONFIG_CODE_OR_DATA_MISMATCH")
        if args.resume.name != "last.pt":
            raise ValueError("RESUME_REQUIRES_LAST_CHECKPOINT")
        sibling = args.resume.parent / "best.pt"
        if sha256(sibling) != saved["best_sha256"]:
            previous = args.resume.parent / "previous-best.pt"
            if previous.exists() and sha256(previous) == saved["best_sha256"]:
                sibling = previous
        best = torch.load(sibling, map_location="cpu", weights_only=True)
        if best["experiment_id"] != identity or sha256(sibling) != saved["best_sha256"]:
            raise ValueError("RESUME_BEST_CHECKPOINT_MISMATCH")
        model.load_state_dict(saved["model"])
        optimizer.load_state_dict(saved["optimizer"])
        for state in optimizer.state.values():
            for k, v in state.items():
                if isinstance(v, torch.Tensor):
                    state[k] = v.to(device)
        scheduler.load_state_dict(saved["scheduler"])
        scaler.load_state_dict(saved["scaler"])
        start, best_score, best_epoch, stale, global_step, rows = [saved[k] for k in (
            "next_epoch", "best_score", "best_epoch", "stale_epochs", "global_step", "history")]
        if args.resume.resolve() != (output / "last.pt").resolve():
            shutil.copyfile(sibling, output / "best.pt")
            shutil.copyfile(args.resume, output / "last.pt")
        elif sibling.name != "best.pt":
            shutil.copyfile(sibling, output / "best.pt")
        restore_rng(saved["rng"])
    rewrite_history(output, rows)
    write_json(output / "run.json", {"experiment_id": identity, "config": c, "code": code,
               "device": str(device), "torch": str(torch.__version__), "cuda": torch.version.cuda,
               "gpu": torch.cuda.get_device_name(0) if device.type == "cuda" else None,
               "parameter_count": sum(p.numel() for p in model.parameters()), "windows": full_counts,
               "active_graph": "learned_directed" if c["learned_graph"] else "fixed_walking",
               "reference_graph_used_for_convolution": not c["learned_graph"],
               "selection": "Minimum validation mean total vehicle MAE at 15/30/60; test opt-in only"})
    completed = start
    for epoch in range(start, c["epochs"] if stale < c["patience"] else start):
        before = time.perf_counter()
        model.train()
        total_loss, count, batches, skipped = 0., 0, 0, 0
        for i, (x, y, mask, clock, _) in enumerate(loader(windows["train"], c, True, epoch)):
            if c["max_train_batches"] is not None and i >= c["max_train_batches"]:
                break
            y, mask = y.to(device), mask.to(device)
            optimizer.zero_grad(set_to_none=True)
            with torch.autocast(device_type=device.type, dtype=torch.float16, enabled=amp):
                loss = masked_loss(model(x.to(device), clock.to(device)), y, mask)
            if loss is None:
                continue
            if not torch.isfinite(loss):
                raise FloatingPointError("NONFINITE_TRAINING_LOSS")
            scale_before = scaler.get_scale()
            scaler.scale(loss).backward()
            scaler.unscale_(optimizer)
            torch.nn.utils.clip_grad_norm_(model.parameters(), c["gradient_clip"], error_if_nonfinite=not amp)
            scaler.step(optimizer)
            scaler.update()
            updated = scaler.get_scale() >= scale_before
            skipped += int(not updated)
            global_step += int(updated)
            n = int(mask.sum())
            total_loss += float(loss.detach()) * n
            count += n
            batches += 1
        if not count:
            raise ValueError("NO_TRAINING_TARGETS")
        result = evaluate(model, loader(windows["validation"], c), data, device,
                          c["report_horizons"], c["max_validation_batches"])
        score = monitor_score(result)
        improved = score < best_score - c["minimum_improvement"]
        if improved:
            best_score, best_epoch, stale = score, epoch, 0
        else:
            stale += 1
        lr = optimizer.param_groups[0]["lr"]
        scheduler.step()
        row = {"epoch": epoch + 1, "global_step": global_step, "train_normalized_mae": total_loss / count,
               "validation_total_mae": score, "learning_rate": lr,
               "seconds": time.perf_counter() - before, "train_batches": batches,
               "amp_skipped_steps": skipped, "best": improved}
        rows.append(row)
        checkpoint = {"format_version": 1, "experiment_id": identity, "config": c, "code": code,
                      "model": model.state_dict(), "optimizer": optimizer.state_dict(),
                      "scheduler": scheduler.state_dict(), "scaler": scaler.state_dict(), "rng": rng_state(),
                      "next_epoch": epoch + 1, "best_score": best_score, "best_epoch": best_epoch,
                      "stale_epochs": stale, "global_step": global_step, "history": rows}
        # Preserve previous best if interrupted between the two checkpoint writes.
        if improved:
            if (output / "best.pt").exists():
                shutil.copyfile(output / "best.pt", output / "previous-best.pt")
            save_checkpoint(output / "best.pt", checkpoint)
        checkpoint["best_sha256"] = sha256(output / "best.pt")
        save_checkpoint(output / "last.pt", checkpoint)
        completed = epoch + 1
        rewrite_history(output, rows)
        write_json(output / f"validation-epoch-{epoch+1:03d}.json", result)
        write_json(output / "status.json", {"state": "training", "epoch": completed, "test_evaluated": False})
        backup_run(output, args.backup_dir, identity)
        print(json.dumps(row), flush=True)
        if stale >= c["patience"] or (args.stop_after_epochs and completed >= args.stop_after_epochs):
            break
    best = torch.load(output / "best.pt", map_location="cpu", weights_only=True)
    model.load_state_dict(best["model"])
    model.eval()
    x, _, _, clock, _ = next(iter(loader(windows["validation"], c)))
    diagnostic = model.graph_diagnostics(x[:1].to(device), clock[:1].to(device))
    graph_arrays = {k: v.cpu().numpy() for k, v in diagnostic.items()}
    graph_arrays.update(node_ids=data["node_ids"], checkpoint_sha256=np.asarray(sha256(output / "best.pt")),
                        dataset_id=np.asarray(meta["dataset_id"]), learned_graph=np.asarray(c["learned_graph"]))
    np.savez_compressed(output / "validation_graphs.npz", **graph_arrays)
    write_json(output / "graph_diagnostics.json", {"checkpoint_sha256": sha256(output / "best.pt"),
               "dataset_id": meta["dataset_id"], "node_ids": meta["node_ids"],
               "active_graph": "learned_directed" if c["learned_graph"] else "fixed_walking",
               "reference_graph_used": not c["learned_graph"], "receptive_field": model.receptive_field,
               "note": "Static learned adjacency; not interpreted as physical traffic directions."})
    if args.evaluate_test:
        score_test(output, data, meta, device, code)
    write_json(output / "status.json", {
        "state": "smoke_complete" if args.smoke else "complete" if completed >= c["epochs"] or stale >= c["patience"]
        else "checkpoint_ready", "best_epoch": best_epoch + 1, "best_validation_total_mae": best_score,
        "test_evaluated": (output / "test_metrics.json").exists()})
    backup_run(output, args.backup_dir, identity)
    print("Checkpoint ready:", output / "best.pt", flush=True)


def train(args):
    args.output.mkdir(parents=True, exist_ok=True)
    with (args.output / ".train.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        train_locked(args)


def evaluate_run(args):
    data, meta = load_dataset(args.data)
    device = initialize(42, args.cpu_threads, args.device)
    with (args.run / ".train.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        report = score_test(args.run, data, meta, device, source_hashes())
        status = read_json(args.run / "status.json")
        status["test_evaluated"] = True
        write_json(args.run / "status.json", status)
        print(json.dumps(report), flush=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("prepare", "preflight", "train", "evaluate"):
        p = commands.add_parser(name)
        p.add_argument("--data", type=Path, default=DEFAULT_DATA)
        if name != "evaluate":
            p.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
        if name != "prepare":
            p.add_argument("--device", choices=("cpu", "cuda"), default="cuda")
            p.add_argument("--cpu-threads", type=int, default=2)
        if name != "evaluate":
            p.add_argument("--output", type=Path, required=True)
        if name == "prepare":
            p.add_argument("--graph", type=Path)
        if name == "preflight":
            p.add_argument("--steps", type=int, default=2)
            p.add_argument("--batch-size", type=int)
        if name == "train":
            p.add_argument("--smoke", action="store_true")
            p.add_argument("--epochs", type=int)
            p.add_argument("--seed", type=int)
            p.add_argument("--resume", type=Path)
            p.add_argument("--stop-after-epochs", type=int)
            p.add_argument("--evaluate-test", action="store_true")
            p.add_argument("--allow-cpu-full", action="store_true", help="Explicit test/debug override")
            p.add_argument("--backup-dir", type=Path)
        if name == "evaluate":
            p.add_argument("--run", type=Path, required=True)
    p = commands.add_parser("package")
    p.add_argument("--prepared", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p = commands.add_parser("verify-package")
    p.add_argument("--root", type=Path, default=ROOT)
    args = parser.parse_args(argv)
    from .packaging import package, prepare, verify_package
    if args.command == "prepare":
        c, data, meta = context(args)
        print(json.dumps(prepare(args.data, args.config, args.graph, args.output, c, data, meta)))
    elif args.command == "package":
        package(args.prepared, args.output)
    elif args.command == "verify-package":
        print(json.dumps(verify_package(args.root)))
    elif args.command == "preflight":
        preflight(args)
    elif args.command == "train":
        train(args)
    elif args.command == "evaluate":
        evaluate_run(args)


if __name__ == "__main__":
    main()
