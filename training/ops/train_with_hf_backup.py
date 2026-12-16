"""Detached DSTFGCN supervisor: consistent epoch snapshots, public HF backup and verification."""

import argparse
import csv
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from traffic_platform.training.common import read_json, sha256, write_json


def now():
    return datetime.now(timezone.utc).isoformat()


def copy_regular(source, target):
    if source.is_symlink() or not source.is_file():
        raise ValueError("EXPECTED_REGULAR_ARTIFACT: " + source.name)
    with source.open("rb") as src, target.open("wb") as dst:
        shutil.copyfileobj(src, dst)


def take_snapshot(run, storage):
    """Atomic checkpoints may advance independently. Reject mixed-epoch copies."""
    import torch

    storage.mkdir(parents=True, exist_ok=True)
    temporary = storage / (".partial-" + uuid.uuid4().hex)
    temporary.mkdir(mode=0o700)
    try:
        for name in ("last.pt", "best.pt", "run.json"):
            copy_regular(run / name, temporary / name)
        last = torch.load(temporary / "last.pt", map_location="cpu", weights_only=True)
        best = torch.load(temporary / "best.pt", map_location="cpu", weights_only=True)
        info = read_json(temporary / "run.json")
        epoch = int(last["next_epoch"])
        if (
            last["experiment_id"] != best["experiment_id"]
            or last["experiment_id"] != info["experiment_id"]
            or last["best_epoch"] != best["best_epoch"]
            or last["best_score"] != best["best_score"]
            or best["next_epoch"] != last["best_epoch"] + 1
            or best["next_epoch"] > epoch
            or sha256(temporary / "best.pt") != last["best_sha256"]
        ):
            raise ValueError("CHECKPOINTS_ADVANCED_DURING_SNAPSHOT")
        for n in {epoch, last["best_epoch"] + 1}:
            name = f"validation-epoch-{n:03d}.json"
            copy_regular(run / name, temporary / name)
            read_json(temporary / name)
        with (run / "history.csv").open(newline="") as stream:
            reader = csv.DictReader(stream)
            fields = reader.fieldnames
            rows = [r for r in reader if int(r["epoch"]) <= epoch]
        if not rows or int(rows[-1]["epoch"]) != epoch or int(rows[-1]["global_step"]) != last["global_step"]:
            raise ValueError("HISTORY_NOT_YET_COMMITTED")
        with (temporary / "history.csv").open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)
        write_json(
            temporary / "status.json",
            {
                "state": "checkpoint_snapshot",
                "completed_epoch": epoch,
                "best_epoch": last["best_epoch"] + 1,
                "best_validation_total_mae": last["best_score"],
                "test_evaluated": False,
            },
        )
        manifest = {
            "created_at": now(),
            "epoch": epoch,
            "best_epoch": last["best_epoch"] + 1,
            "best_validation_total_mae": last["best_score"],
            "experiment_id": last["experiment_id"],
            "dataset_id": info["config"]["dataset_id"],
            "files": {
                p.name: {"bytes": p.stat().st_size, "sha256": sha256(p)} for p in sorted(temporary.iterdir())
            },
        }
        write_json(temporary / "snapshot.json", manifest)
        target = storage / f"epoch-{epoch:04d}"
        if target.exists():
            previous = read_json(target / "snapshot.json")
            if previous["files"]["last.pt"]["sha256"] != manifest["files"]["last.pt"]["sha256"]:
                raise ValueError("EPOCH_SNAPSHOT_CONFLICT")
            shutil.rmtree(temporary)
        else:
            temporary.replace(target)
        return target
    except Exception:
        shutil.rmtree(temporary, ignore_errors=True)
        raise


def verify_remote_file(item, local):
    if item.size != local.stat().st_size:
        raise ValueError("REMOTE_SIZE_MISMATCH: " + local.name)
    if item.lfs:
        expected = getattr(item.lfs, "sha256", None) or item.lfs["sha256"]
        if expected != sha256(local):
            raise ValueError("REMOTE_SHA256_MISMATCH: " + local.name)
    else:
        payload = local.read_bytes()
        expected = hashlib.sha1(b"blob " + str(len(payload)).encode() + b"\0" + payload).hexdigest()
        if item.blob_id != expected:
            raise ValueError("REMOTE_GIT_HASH_MISMATCH: " + local.name)


def upload_snapshot(snapshot, repo, run_name, token_file, hf_bin="hf"):
    from huggingface_hub import HfApi

    token = token_file.read_text().strip()
    if not token:
        raise ValueError("EMPTY_BACKUP_TOKEN")
    api = HfApi(token=token)
    if api.repo_info(repo, repo_type="model").private is not False:
        raise ValueError("EXPECTED_PUBLIC_BACKUP_REPO")
    env = dict(os.environ, HF_TOKEN=token, HF_HUB_DISABLE_PROGRESS_BARS="1")
    prefix = f"runs/{run_name}/checkpoints/{snapshot.name}"

    def upload(local, remote, message):
        result = subprocess.run(
            [
                hf_bin,
                "upload",
                repo,
                str(local),
                remote,
                "--type",
                "model",
                "--commit-message",
                message,
                "--format",
                "json",
            ],
            env=env,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=180,
        )
        if result.returncode:
            detail = (result.stderr or result.stdout)[-2000:].replace(token, "[REDACTED]")
            raise RuntimeError("HF_UPLOAD_FAILED: " + detail)

    upload(snapshot, prefix, f"Back up {run_name} {snapshot.name}")
    info = api.repo_info(repo, repo_type="model", files_metadata=True)
    remote = {p.rfilename: p for p in info.siblings}
    manifest = read_json(snapshot / "snapshot.json")
    for name in [*manifest["files"], "snapshot.json"]:
        verify_remote_file(remote[prefix + "/" + name], snapshot / name)
    receipt = {
        "verified_at": now(),
        "repo": repo,
        "run_name": run_name,
        "epoch": manifest["epoch"],
        "best_epoch": manifest["best_epoch"],
        "checkpoint_prefix": prefix,
        "checkpoint_revision": info.sha,
        "snapshot_sha256": sha256(snapshot / "snapshot.json"),
        "verified": True,
    }
    pointer = snapshot.parent / "latest.json"
    write_json(pointer, receipt)
    pointer_path = f"runs/{run_name}/latest.json"
    upload(pointer, pointer_path, f"Record verified recovery point {run_name} epoch {manifest['epoch']}")
    head = api.repo_info(repo, repo_type="model", files_metadata=True)
    verify_remote_file({p.rfilename: p for p in head.siblings}[pointer_path], pointer)
    receipt["pointer_revision"] = head.sha
    return receipt


def clean_training_env():
    env = dict(os.environ)
    for name in ("HF_TOKEN", "HF_HUB_TOKEN", "HUGGINGFACE_HUB_TOKEN", "DISCORD_WEBHOOK_URL"):
        env.pop(name, None)
    return env


def supervise(args):
    run = args.run.resolve()
    run.mkdir(parents=True, exist_ok=True)
    backup_root = args.state.resolve()
    backup_root.mkdir(parents=True, exist_ok=True)
    lock = (backup_root / "supervisor.lock").open("a")
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    command = json.loads(args.command.read_text())
    if not isinstance(command, list) or not command or not all(isinstance(x, str) for x in command):
        raise ValueError("EXPECTED_COMMAND_ARGUMENT_ARRAY")
    stop_requested = False

    def stop(signum, frame):
        nonlocal stop_requested
        stop_requested = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    state = {
        "started_at": now(),
        "repo": args.repo,
        "run_name": args.run_name,
        "supervisor_pid": os.getpid(),
        "verified_backup": None,
    }
    write_json(backup_root / "supervisor.json", state)
    log = (backup_root / "train.log").open("a", buffering=1)
    child = subprocess.Popen(
        command, stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, env=clean_training_env()
    )
    state["trainer_pid"] = child.pid
    previous_epoch, retry_at = 0, 0.0
    while child.poll() is None and not stop_requested:
        state.update(state="training", heartbeat_at=now())
        try:
            if (run / "last.pt").exists() and time.monotonic() >= retry_at:
                snapshot = take_snapshot(run, backup_root / "snapshots")
                epoch = read_json(snapshot / "snapshot.json")["epoch"]
                if epoch > previous_epoch:
                    receipt = upload_snapshot(
                        snapshot, args.repo, args.run_name, args.token_file, args.hf_bin
                    )
                    state["verified_backup"] = receipt
                    state.pop("backup_error", None)
                    previous_epoch = epoch
                    print(json.dumps(receipt), flush=True)
        except Exception as exc:
            state["backup_error"] = f"{type(exc).__name__}: {exc}"
            retry_at = time.monotonic() + 15
            print(json.dumps({"backup_error": state["backup_error"]}), flush=True)
        write_json(backup_root / "supervisor.json", state)
        time.sleep(args.poll_seconds)
    if stop_requested and child.poll() is None:
        child.terminate()
    try:
        code = child.wait(timeout=30)
    except subprocess.TimeoutExpired:
        child.kill()
        code = child.wait()
    log.close()
    final_receipt = None
    for attempt in range(3):
        try:
            snapshot = take_snapshot(run, backup_root / "snapshots")
            final_receipt = upload_snapshot(snapshot, args.repo, args.run_name, args.token_file, args.hf_bin)
            break
        except Exception as exc:
            state["backup_error"] = f"{type(exc).__name__}: {exc}"
            if attempt < 2:
                time.sleep(5)
    if final_receipt:
        state["verified_backup"] = final_receipt
        state.pop("backup_error", None)
    state.update(
        state="complete" if code == 0 and final_receipt else "failed" if code else "backup_unconfirmed",
        trainer_exit_code=code,
        finished_at=now(),
    )
    write_json(backup_root / "supervisor.json", state)
    print(json.dumps(state), flush=True)
    lock.close()
    return 0 if state["state"] == "complete" else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", type=Path, required=True)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--command", type=Path, required=True)
    parser.add_argument("--repo", required=True)
    parser.add_argument("--run-name", required=True)
    parser.add_argument("--token-file", type=Path, required=True)
    parser.add_argument("--hf-bin", default="hf")
    parser.add_argument("--poll-seconds", type=int, default=15)
    args = parser.parse_args()
    raise SystemExit(supervise(args))
