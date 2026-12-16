"""Detached MTGNN training with verified HF snapshots, final evaluation and optional Pod stop.

Only executes when explicitly launched on a supplied CUDA runtime. Preparation
does not create compute, repositories or upload artifacts.
"""

import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "training/ops"))
from traffic_platform.experiments.mtgnn.engine import load_config, source_hashes  # noqa: E402
from traffic_platform.training.common import read_json, sha256, write_json  # noqa: E402
from train_with_hf_backup import now, take_snapshot, upload_snapshot, verify_remote_file  # noqa: E402


def training_environment():
    env = dict(os.environ)
    for key in ("HF_TOKEN", "HF_HUB_TOKEN", "HUGGINGFACE_HUB_TOKEN", "RUNPOD_API_KEY"):
        env.pop(key, None)
    env["CUBLAS_WORKSPACE_CONFIG"] = ":4096:8"
    env["PYTHONPATH"] = str(ROOT / "src")
    env["PATH"] = str(Path(sys.executable).parent) + ":" + env.get("PATH", "")
    return env


def upload_verified(folder, prefix, repo, token_file, hf_bin):
    from huggingface_hub import HfApi
    token = token_file.read_text().strip()
    env = dict(os.environ, HF_TOKEN=token, HF_HUB_DISABLE_PROGRESS_BARS="1")
    result = subprocess.run([str(hf_bin), "upload", repo, str(folder), prefix, "--type", "model",
                             "--commit-message", "MTGNN verified artifacts", "--format", "json"],
                            env=env, capture_output=True, timeout=300, stdin=subprocess.DEVNULL)
    if result.returncode:
        raise RuntimeError("HF_ARTIFACT_UPLOAD_FAILED")
    head = HfApi(token=token).repo_info(repo, files_metadata=True)
    remote = {p.rfilename:p for p in head.siblings}
    files = {}
    for path in sorted(folder.rglob("*")):
        if path.is_file():
            assert not path.is_symlink()
            name = path.relative_to(folder).as_posix()
            verify_remote_file(remote[prefix+"/"+name], path)
            files[name] = {"bytes":path.stat().st_size,"sha256":sha256(path)}
    return {"verified":True,"repo":repo,"revision":head.sha,"prefix":prefix,
            "files":files,"verified_at":now()}


def bound_pod(expected, stop=False):
    env = dict(p.split(b"=",1) for p in Path("/proc/1/environ").read_bytes().split(b"\0") if b"=" in p)
    pod, key = env[b"RUNPOD_POD_ID"].decode(), env[b"RUNPOD_API_KEY"].decode()
    if pod != expected:
        raise ValueError("POD_IDENTITY_MISMATCH")
    url = "https://api.runpod.io/v2/pods/"+pod
    request = urllib.request.Request(url, headers={"Authorization":"Bearer "+key})
    with urllib.request.urlopen(request,timeout=30) as response:
        info = json.load(response)
    if info["id"] != expected or "stop" not in info.get("actions",[]):
        raise ValueError("BOUND_POD_STOP_UNAVAILABLE")
    if stop:
        request = urllib.request.Request(url+"/action",data=b'{"action":"stop"}',
                                         headers={"Authorization":"Bearer "+key,"Content-Type":"application/json"})
        with urllib.request.urlopen(request,timeout=30) as response:
            response.read()
    return {"pod_id":pod,"status":info["status"],"stop_available":True}


def final_backup(run, state, args):
    import torch
    last = torch.load(run/"last.pt",map_location="cpu",weights_only=True)
    best = torch.load(run/"best.pt",map_location="cpu",weights_only=True)
    status, test = read_json(run/"status.json"), read_json(run/"test_metrics.json")
    expected_windows = read_json(ROOT/"preparation.json")["windows"]["test"]
    if (status["state"] != "complete" or not status["test_evaluated"]
            or last["config"]["model"] != "mtgnn" or last["config"]["mode"] != "full"
            or best["experiment_id"] != last["experiment_id"] or test["experiment_id"] != last["experiment_id"]
            or test["checkpoint_sha256"] != sha256(run/"best.pt")
            or last["best_sha256"] != test["checkpoint_sha256"] or test["windows"] != expected_windows):
        raise ValueError("FINAL_ARTIFACT_IDENTITY_MISMATCH")
    folder = ROOT/"final"/args.run_name
    folder.mkdir(parents=True,exist_ok=True)
    shutil.copyfile(state/"train.log",run/"train.log")
    allowed = {"best.pt","last.pt","run.json","status.json","history.csv","train.log",
               "test_metrics.json","validation_graphs.npz","graph_diagnostics.json","evaluation.log"}
    assert allowed <= {p.name for p in run.iterdir()}
    archive = folder/"final-results.tar.gz"
    temp = folder/"final-results.tar.gz.partial"
    with tarfile.open(temp,"w:gz") as tar:
        for path in sorted(run.iterdir()):
            if path.name in allowed or re.fullmatch(r"validation-epoch-\d+\.json",path.name):
                assert path.is_file() and not path.is_symlink()
                tar.add(path,arcname="run/"+path.name,recursive=False)
        for path in (ROOT/"training/mtgnn").glob("*.py"):
            tar.add(path,arcname="operations/"+path.name,recursive=False)
    temp.replace(archive)
    for name in ("test_metrics.json","run.json","status.json","history.csv","validation_graphs.npz",
                 "graph_diagnostics.json","best.pt","last.pt"):
        shutil.copyfile(run/name,folder/name)
    write_json(folder/"final-results.json",{"model":"mtgnn","run_name":args.run_name,
               "experiment_id":last["experiment_id"],"dataset_id":last["config"]["dataset_id"],
               "completed_epoch":last["next_epoch"],"best_epoch":last["best_epoch"]+1,"test_evaluated":True,
               "archive_sha256":sha256(archive),"archive_bytes":archive.stat().st_size})
    receipt = upload_verified(folder,"runs/"+args.run_name+"/final",args.repo,args.token_file,args.hf_bin)
    write_json(state/"verified-final-backup.json",receipt)
    pointer = ROOT/"final-receipt"/args.run_name
    pointer.mkdir(parents=True,exist_ok=True)
    write_json(pointer/"verified-final-backup.json",receipt)
    upload_verified(pointer,"runs/"+args.run_name+"/final",args.repo,args.token_file,args.hf_bin)
    return receipt


def archive_prepared(target):
    from traffic_platform.experiments.mtgnn.packaging import verify_package
    verify_package(ROOT)
    manifest = read_json(ROOT/"PACKAGE_MANIFEST.json")
    with tarfile.open(target,"w:gz") as tar:
        for name in sorted([*manifest["files"],"PACKAGE_MANIFEST.json"]):
            path = ROOT/name
            assert path.is_file() and not path.is_symlink()
            tar.add(path,arcname=name,recursive=False)


def worker(args):
    import torch
    state, run = ROOT/"backup"/args.run_name, ROOT/"runs"/args.run_name
    state.mkdir(parents=True,exist_ok=True)
    lock = (state/"worker.lock").open("a")
    fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    from traffic_platform.experiments.mtgnn.packaging import verify_package
    verify_package(ROOT)
    if not torch.cuda.is_available():
        raise ValueError("CUDA_UNAVAILABLE")
    c = load_config(args.config)
    if args.stop_after_backup:
        bound_pod(args.expected_pod)
    from huggingface_hub import HfApi
    if HfApi(token=args.token_file.read_text().strip()).repo_info(args.repo).private is not False:
        raise ValueError("EXPECTED_PUBLIC_ARTIFACT_REPO")
    launcher = [sys.executable,str(ROOT/"scripts/train_mtgnn.py")]
    base = ["--device","cuda","--config",str(args.config)]
    preflight = state/"gpu-preflight.json"
    subprocess.run(launcher+["preflight",*base,"--output",str(preflight)],check=True,env=training_environment())
    report = read_json(preflight)
    if not report["passed"] or report["code"] != source_hashes() or report["batch_size"] != c["batch_size"]:
        raise ValueError("GPU_PREFLIGHT_MISMATCH")
    smoke = ROOT/"runs"/(args.run_name+"-gpu-smoke")
    subprocess.run(launcher+["train",*base,"--smoke","--output",str(smoke)],check=True,env=training_environment())
    snapshot = take_snapshot(smoke,state/"smoke-snapshots")
    receipt = upload_snapshot(snapshot,args.repo,args.run_name+"-gpu-smoke",args.token_file,str(args.hf_bin))
    write_json(state/"verified-smoke-backup.json",receipt)
    prepared = ROOT/"prepared-upload"/args.run_name
    prepared.mkdir(parents=True,exist_ok=True)
    archive_prepared(prepared/"mtgnn-prepared.tar.gz")
    shutil.copyfile(preflight,prepared/"gpu-preflight.json")
    shutil.copyfile(args.config,prepared/"selected-config.yaml")
    write_json(prepared/"gpu-smoke-backup.json",receipt)
    prepared_receipt = upload_verified(prepared,"prepared/"+args.run_name,args.repo,args.token_file,args.hf_bin)
    write_json(state/"verified-prepared-backup.json",prepared_receipt)
    command = launcher+["train",*base,"--output",str(run)]
    write_json(state/"train-command.json",command)
    write_json(state/"workflow.json",{"state":"training","heartbeat_at":now()})
    with (state/"supervisor.log").open("a") as stream:
        subprocess.run([sys.executable,str(ROOT/"training/ops/train_with_hf_backup.py"),
                        "--run",str(run),"--state",str(state),"--command",str(state/"train-command.json"),
                        "--repo",args.repo,"--run-name",args.run_name,"--token-file",str(args.token_file),
                        "--hf-bin",str(args.hf_bin)],check=True,env=training_environment(),
                       stdin=subprocess.DEVNULL,stdout=stream,stderr=subprocess.STDOUT)
    write_json(state/"workflow.json",{"state":"evaluating_frozen_best","heartbeat_at":now()})
    with (run/"evaluation.log").open("a") as stream:
        subprocess.run(launcher+["evaluate","--device","cuda","--run",str(run)],check=True,
                       env=training_environment(),stdout=stream,stderr=subprocess.STDOUT)
    receipt = None
    while receipt is None:
        try:
            receipt = final_backup(run,state,args)
        except Exception as exc:
            write_json(state/"workflow.json",{"state":"final_backup_retry_pod_kept_running",
                       "error_type":type(exc).__name__,"heartbeat_at":now()})
            time.sleep(15)
    write_json(state/"workflow.json",{"state":"complete","final_backup":receipt,"heartbeat_at":now()})
    if args.stop_after_backup:
        while True:
            processes = subprocess.check_output(["nvidia-smi","--query-compute-apps=pid","--format=csv,noheader"],text=True)
            # The coordinator may initialize a CUDA context while checking availability.
            others = [line.strip() for line in processes.splitlines() if line.strip() != str(os.getpid())]
            if others:
                time.sleep(15)
                continue
            write_json(state/"workflow.json",{"state":"requesting_stop_after_verified_final_backup",
                                               "final_backup":receipt,"heartbeat_at":now()})
            try:
                bound_pod(args.expected_pod,stop=True)
                write_json(state/"workflow.json",{"state":"stop_request_accepted","final_backup":receipt})
                break
            except Exception:
                time.sleep(15)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--repo",required=True)
    p.add_argument("--token-file",type=Path,required=True)
    p.add_argument("--config",type=Path,default=ROOT/"config/experiments/mtgnn-28.yaml")
    p.add_argument("--run-name",default="mtgnn-learned-seed42-v1")
    p.add_argument("--hf-bin",type=Path,default=Path(sys.executable).parent/"hf")
    p.add_argument("--stop-after-backup",action="store_true")
    p.add_argument("--expected-pod")
    p.add_argument("--worker",action="store_true")
    args = p.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9_-]+",args.run_name):
        p.error("invalid run name")
    if args.stop_after_backup and not args.expected_pod:
        p.error("--expected-pod is required to stop a Pod")
    args.config,args.token_file = args.config.resolve(),args.token_file.resolve()
    state = ROOT/"backup"/args.run_name
    state.mkdir(parents=True,exist_ok=True)
    if args.worker:
        try:
            worker(args)
        except Exception as exc:
            write_json(state/"workflow.json",{"state":"failed_pod_kept_running",
                       "error_type":type(exc).__name__,"heartbeat_at":now()})
            raise
    else:
        lock = (state/"launch.lock").open("a")
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if (state/"launch.json").exists():
            raise ValueError("WORKFLOW_ALREADY_LAUNCHED")
        argv = [sys.executable,str(Path(__file__).resolve()),*sys.argv[1:],"--worker"]
        with (state/"workflow.log").open("a") as log:
            child = subprocess.Popen(argv,cwd=ROOT,env=training_environment(),stdin=subprocess.DEVNULL,
                                     stdout=log,stderr=subprocess.STDOUT,start_new_session=True)
        write_json(state/"launch.json",{"worker_pid":child.pid,"run_name":args.run_name,
                   "repo":args.repo,"stop_after_backup":args.stop_after_backup,"expected_pod":args.expected_pod,
                   "config":str(args.config),"started_at":now()})
        print("Detached workflow launched:",state/"launch.json")


if __name__ == "__main__":
    main()
