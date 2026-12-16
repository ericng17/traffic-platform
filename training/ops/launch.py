"""Bound DSTFGCN GPU launch, HF recovery, final evaluation and verified Pod stop."""
import argparse
import fcntl
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'src'))
from traffic_platform.training.common import read_json, sha256, write_json  # noqa: E402
from train_with_hf_backup import now, take_snapshot, upload_snapshot, verify_remote_file  # noqa: E402

REPO = 'ericng17/traffic-dstfgcn-28cam'
NAME = 'dstfgcn-knn4-seed42-v1'
RUN = ROOT / 'runs' / NAME
STATE = ROOT / 'backup' / NAME
TOKEN = ROOT / 'secrets/hf.token'
PYTHON = sys.executable


def environment():
    env = dict(os.environ)
    for key in ('HF_TOKEN', 'HF_HUB_TOKEN', 'HUGGINGFACE_HUB_TOKEN', 'DISCORD_WEBHOOK_URL'):
        env.pop(key, None)
    env['CUBLAS_WORKSPACE_CONFIG'] = ':4096:8'
    env['PATH'] = str(ROOT / '.venv/bin') + ':' + env.get('PATH', '')
    env['PYTHONPATH'] = str(ROOT / 'src')
    return env


def pod_credentials():
    env = dict(item.split(b'=', 1) for item in Path('/proc/1/environ').read_bytes().split(b'\0') if b'=' in item)
    return env[b'RUNPOD_POD_ID'].decode(), env[b'RUNPOD_API_KEY'].decode()


def bound_pod(stop=False):
    pod, key = pod_credentials()
    expected = read_json(ROOT / 'incoming/pod-binding.json')['pod_id']
    if pod != expected:
        raise ValueError('POD_IDENTITY_CHANGED')
    url = 'https://api.runpod.io/v2/pods/' + pod
    req = urllib.request.Request(url, headers={'Authorization': 'Bearer ' + key})
    with urllib.request.urlopen(req, timeout=30) as response:
        info = json.load(response)
    if info['id'] != expected or 'stop' not in info.get('actions', []):
        raise ValueError('BOUND_POD_STOP_UNAVAILABLE')
    if stop:
        body = json.dumps({'action': 'stop'}).encode()
        req = urllib.request.Request(url + '/action', data=body, headers={
            'Authorization': 'Bearer ' + key, 'Content-Type': 'application/json'})
        with urllib.request.urlopen(req, timeout=30) as response:
            response.read()
    return {'pod_id': pod, 'status': info['status'], 'stop_available': True}


def hf_api():
    from huggingface_hub import HfApi
    return HfApi(token=TOKEN.read_text().strip())


def upload_verified(folder, prefix):
    """Whitelisted staging directory only; revision+hash receipt after upload."""
    api = hf_api()
    if api.repo_info(REPO).private is not False:
        raise ValueError('EXPECTED_PUBLIC_MODEL_REPO')
    env = dict(os.environ, HF_TOKEN=TOKEN.read_text().strip(), HF_HUB_DISABLE_PROGRESS_BARS='1')
    result = subprocess.run([str(ROOT / '.venv/bin/hf'), 'upload', REPO, str(folder), prefix, '--type', 'model',
                             '--commit-message', 'DSTFGCN verified experiment artifacts', '--format', 'json'],
                            env=env, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=300)
    if result.returncode:
        raise RuntimeError('HF_ARTIFACT_UPLOAD_FAILED')
    head = api.repo_info(REPO, files_metadata=True)
    remote = {p.rfilename: p for p in head.siblings}
    files = {}
    for path in sorted(folder.rglob('*')):
        if path.is_file():
            name = path.relative_to(folder).as_posix()
            verify_remote_file(remote[prefix.rstrip('/') + '/' + name], path)
            files[name] = {'sha256': sha256(path), 'bytes': path.stat().st_size}
    return {'verified': True, 'repo': REPO, 'prefix': prefix, 'revision': head.sha,
            'files': files, 'verified_at': now()}


def publish_card(complete=False):
    state = ('Full training and frozen-best test evaluation completed; final artifacts verified on HF.'
             if complete else 'GPU preflight and smoke backup passed. Full training is starting; no test score yet.')
    content = '''---
library_name: pytorch
tags:
- dstfgcn
- traffic-forecasting
- time-series
---

# DSTFGCN — YOLOv8, 28 HCMC cameras

'''+state+'''

Dataset: 39,650 one-minute steps, 28 cameras, four vehicle groups; identical
immutable dataset and chronological splits used by STGCN, DCRNN and GraphWaveNet.
Target is mean vehicle presence within ROI, not crossing flow. Only original
eligible labels are scored; missing labels are masked and real zeros retained.

History: 60 one-minute steps. Output: 60 separate future one-minute steps.
Reporting leads: 15, 30, 60 minutes. Fixed Gaussian walking kNN4 graph has 64
undirected edges; it is a distance-neighbor prior rather than directed road connectivity.
DSTFGCN adds input-dependent spatial and learned node/calendar temporal graphs.
1,714,062 parameters; seed42, batch32, FP32, Adam; max100 epochs, patience15.
Best checkpoint is selected by validation mean total-vehicle MAE at the three leads.

Dataset ID: `3ff01b6a916b9243ece0cff19eb44fac5b47626fa442a846bc3e8bf23cd0a081`.

This is a thesis task adaptation, not a reproduction of PeMS paper scores.
Architecture: Pan et al., Neural Networks 201 (2026), 108989,
[author repository](https://github.com/SYLan2019/DSTFGCN), pinned commit
`85d8659ad04782611356a1a959dcbca07025a3b1`. Independent implementation; author
source is not distributed in the package. Original-size CPU forward and input
gradient parity were verified. Adaptations are documented in the prepared ZIP.

- [Prepared source, dataset, graph and GPU preflight](prepared/yolov8-28cam-1min-v1)
- [Verified checkpoint recovery pointer](runs/dstfgcn-knn4-seed42-v1/latest.json)
- [Complete final archive and test metrics](runs/dstfgcn-knn4-seed42-v1/final)

GPU: RTX 2000 Ada 16 GB, PyTorch 2.8.0+cu129. Training runs detached from SSH.
Epoch checkpoints are backed up and checked against Hub hashes. Automatic stop
is bound to the supplied Pod and occurs only after final evaluation and verified
final backup. No credentials or original images are included in the artifacts.
'''
    folder = ROOT / 'model-card'
    folder.mkdir(exist_ok=True)
    path = folder / 'README.md'
    path.write_text(content)
    api = hf_api()
    commit = api.upload_file(path_or_fileobj=str(path), path_in_repo='README.md', repo_id=REPO,
                             commit_message='Record DSTFGCN completion' if complete else 'Record DSTFGCN GPU launch')
    info = api.repo_info(REPO, revision=commit.oid, files_metadata=True)
    verify_remote_file({p.rfilename:p for p in info.siblings}['README.md'],path)


def command(output, smoke=False):
    args = [PYTHON, '-u', str(ROOT / 'scripts/train_dstfgcn.py'), 'train', '--device', 'cuda',
            '--output', str(output)]
    if smoke:
        args.append('--smoke')
    return args


def check():
    import torch
    assert torch.cuda.is_available()
    gpu = read_json(ROOT / 'data/validation/dstfgcn-gpu-preflight.json')
    assert gpu['passed'] and gpu['gpu_checked'] and gpu['batch_size'] == 32
    pod = bound_pod()
    account = hf_api().whoami()
    assert account['name'] == 'ericng17'
    info = hf_api().repo_info(REPO)
    assert info.private is False
    STATE.mkdir(parents=True, exist_ok=True)
    write_json(STATE / 'gpu-ready.json', {'passed': True, 'pod': pod, 'repo': REPO,
                                         'gpu': gpu['gpu'], 'batch_size': 32, 'checked_at': now()})
    print(json.dumps({'gpu_ready': True, 'pod': pod, 'repo': REPO}), flush=True)


def prepare_backups():
    smoke_name = NAME + '-gpu-smoke'
    smoke = ROOT / 'runs' / smoke_name
    if not (smoke / 'status.json').exists():
        subprocess.run(command(smoke, True), check=True, cwd=ROOT, env=environment())
    if read_json(smoke / 'status.json')['state'] != 'smoke_complete':
        raise ValueError('GPU_SMOKE_INCOMPLETE')
    snapshot = take_snapshot(smoke, ROOT / 'backup' / smoke_name / 'snapshots')
    receipt = upload_snapshot(snapshot, REPO, smoke_name, TOKEN, str(ROOT / '.venv/bin/hf'))
    write_json(STATE / 'gpu-smoke-backup.json', receipt)
    # Preparation is the exact preflighted package, separate from checkpoints.
    folder = ROOT / 'prepared-upload'
    folder.mkdir(exist_ok=True)
    import shutil
    shutil.copyfile(ROOT / 'incoming/dstfgcn-28-gpu-ready.zip', folder / 'dstfgcn-28-gpu-ready.zip')
    shutil.copyfile(ROOT / 'PACKAGE_MANIFEST.json', folder / 'PACKAGE_MANIFEST.json')
    shutil.copyfile(ROOT / 'data/validation/dstfgcn-gpu-preflight.json', folder / 'gpu-preflight.json')
    shutil.copyfile(ROOT / 'config/experiments/dstfgcn-28.yaml', folder / 'dstfgcn-28.yaml')
    write_json(folder / 'gpu-smoke-backup.json', receipt)
    prepared = upload_verified(folder, 'prepared/yolov8-28cam-1min-v1')
    write_json(STATE / 'prepared-backup.json', prepared)


def final_backup():
    import torch
    last = torch.load(RUN / 'last.pt', map_location='cpu', weights_only=True)
    best = torch.load(RUN / 'best.pt', map_location='cpu', weights_only=True)
    status = read_json(RUN / 'status.json')
    test = read_json(RUN / 'test_metrics.json')
    if (status['state'] != 'complete' or not status['test_evaluated'] or
            best['experiment_id'] != last['experiment_id'] or
            sha256(RUN / 'best.pt') != last['best_sha256'] or
            test['checkpoint_sha256'] != last['best_sha256'] or
            test['experiment_id'] != last['experiment_id'] or test['windows'] != 4143):
        raise ValueError('FINAL_ARTIFACT_IDENTITY_MISMATCH')
    for row in test['metrics']['horizons_minutes'].values():
        for metric in row.values():
            if metric['n'] <= 0 or any(not math.isfinite(metric[k]) for k in ('mae', 'rmse')):
                raise ValueError('INVALID_FINAL_TEST_METRICS')
    folder = ROOT / 'final' / NAME
    folder.mkdir(parents=True, exist_ok=True)
    import shutil
    shutil.copyfile(STATE / 'train.log', RUN / 'train.log')
    archive = folder / 'final-results.tar.gz'
    allowed = {'last.pt', 'best.pt', 'run.json', 'status.json', 'history.csv', 'train.log',
               'test_metrics.json', 'validation_graphs.npz', 'evaluation.log'}
    with tarfile.open(archive.with_suffix('.partial'), 'w:gz') as tar:
        for path in sorted(RUN.iterdir()):
            if path.name in allowed or (path.name.startswith('validation-epoch-') and path.suffix == '.json'):
                assert path.is_file() and not path.is_symlink()
                tar.add(path, arcname='run/' + path.name, recursive=False)
        for name in ('supervisor.json', 'supervisor.log', 'train-command.json', 'gpu-smoke-backup.json',
                     'gpu-ready.json', 'launch.json', 'prepared-backup.json'):
            path = STATE / name
            if path.is_file():
                tar.add(path, arcname='operations/' + name, recursive=False)
        for path in (ROOT / 'training/ops').glob('*.py'):
            tar.add(path, arcname='operations/source/' + path.name, recursive=False)
    archive.with_suffix('.partial').replace(archive)
    manifest = {'model': 'dstfgcn', 'run_name': NAME, 'experiment_id': last['experiment_id'],
                'dataset_id': last['config']['dataset_id'], 'completed_epoch': last['next_epoch'],
                'best_epoch': last['best_epoch'] + 1, 'test_evaluated': True,
                'archive_sha256': sha256(archive), 'archive_bytes': archive.stat().st_size,
                'pod_id': read_json(ROOT / 'incoming/pod-binding.json')['pod_id'], 'created_at': now()}
    write_json(folder / 'final-results.json', manifest)
    # Plain reviewable metrics/config/learned graphs alongside the complete archive.
    for name in ('test_metrics.json', 'run.json', 'status.json', 'history.csv', 'validation_graphs.npz'):
        shutil.copyfile(RUN / name, folder / name)
    receipt = upload_verified(folder, 'runs/' + NAME + '/final')
    write_json(STATE / 'verified-final-backup.json', receipt)
    pointer = ROOT / 'final-receipt'
    pointer.mkdir(exist_ok=True)
    write_json(pointer / 'verified-final-backup.json', receipt)
    upload_verified(pointer, 'runs/' + NAME + '/final')
    return receipt


def worker():
    lock = (STATE / 'worker.lock').open('a')
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    write_json(STATE / 'workflow.json', {'state': 'preparing_verified_backups', 'heartbeat_at': now()})
    check()
    prepare_backups()
    publish_card()
    args = command(RUN)
    write_json(STATE / 'train-command.json', args)
    supervisor = [PYTHON, '-u', str(ROOT / 'training/ops/train_with_hf_backup.py'),
                  '--run', str(RUN), '--state', str(STATE), '--command', str(STATE / 'train-command.json'),
                  '--repo', REPO, '--run-name', NAME, '--token-file', str(TOKEN), '--poll-seconds', '15',
                  '--hf-bin', str(ROOT / '.venv/bin/hf')]
    write_json(STATE / 'workflow.json', {'state': 'training', 'heartbeat_at': now(), 'auto_stop': True})
    with (STATE / 'supervisor.log').open('a', buffering=1) as stream:
        result = subprocess.run(supervisor, cwd=ROOT, env=environment(), stdout=stream,
                                stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
    if result.returncode:
        raise RuntimeError('TRAINING_OR_CHECKPOINT_BACKUP_FAILED_POD_KEPT_RUNNING')
    write_json(STATE / 'workflow.json', {'state': 'evaluating_frozen_best', 'heartbeat_at': now()})
    with (RUN / 'evaluation.log').open('a') as stream:
        subprocess.run([PYTHON, str(ROOT / 'scripts/train_dstfgcn.py'), 'evaluate', '--device', 'cuda',
                        '--run', str(RUN)], cwd=ROOT, env=environment(), check=True,
                       stdout=stream, stderr=subprocess.STDOUT)
    write_json(STATE / 'workflow.json', {'state': 'verifying_final_backup', 'heartbeat_at': now()})
    receipt = None
    while receipt is None:
        try:
            candidate = final_backup()
            publish_card(complete=True)
            receipt = candidate
        except Exception as exc:
            write_json(STATE / 'workflow.json', {'state': 'final_backup_retry_pod_kept_running',
                                                 'error_type': type(exc).__name__, 'heartbeat_at': now()})
            time.sleep(20)
    while True:
        gpu = subprocess.run(['nvidia-smi', '--query-compute-apps=pid', '--format=csv,noheader'],
                              capture_output=True, text=True, check=True)
        if gpu.stdout.strip():
            write_json(STATE / 'workflow.json', {'state': 'waiting_other_gpu_work_before_stop',
                                                 'final_backup': receipt, 'heartbeat_at': now()})
            time.sleep(15)
            continue
        write_json(STATE / 'workflow.json', {'state': 'requesting_stop_after_verified_final_backup',
                                             'final_backup': receipt, 'heartbeat_at': now()})
        try:
            bound_pod(stop=True)
            write_json(STATE / 'workflow.json', {'state': 'stop_request_accepted',
                                                 'final_backup': receipt, 'heartbeat_at': now()})
            return
        except Exception as exc:
            write_json(STATE / 'workflow.json', {'state': 'stop_retry_after_verified_final_backup',
                                                 'error_type': type(exc).__name__, 'heartbeat_at': now()})
            time.sleep(15)


def status():
    for path in (STATE / 'launch.json', STATE / 'workflow.json', STATE / 'supervisor.json', RUN / 'status.json'):
        if path.exists():
            print(json.dumps({'path': str(path.relative_to(ROOT)), 'value': read_json(path)}))
    for path in (STATE / 'workflow.log', STATE / 'train.log'):
        if path.exists():
            lines = path.read_text(errors='replace').splitlines()
            print(path.name + ':\n' + '\n'.join(lines[-5:]))
    print(subprocess.check_output(['nvidia-smi', '--query-gpu=utilization.gpu,memory.used,memory.total',
                                   '--format=csv,noheader'], text=True).strip())


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--check', action='store_true')
    p.add_argument('--launch', action='store_true')
    p.add_argument('--worker', action='store_true')
    p.add_argument('--status', action='store_true')
    args = p.parse_args()
    STATE.mkdir(parents=True, exist_ok=True)
    if args.check:
        check()
    elif args.status:
        status()
    elif args.launch:
        check()
        lock = (STATE / 'launch.lock').open('a')
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if (STATE / 'launch.json').exists():
            raise ValueError('RUN_ALREADY_LAUNCHED: inspect status before resuming')
        with (STATE / 'workflow.log').open('a', buffering=1) as stream:
            child = subprocess.Popen([PYTHON, '-u', str(Path(__file__).resolve()), '--worker'], cwd=ROOT,
                                     env=environment(), stdin=subprocess.DEVNULL, stdout=stream,
                                     stderr=subprocess.STDOUT, start_new_session=True)
        record = {'worker_pid': child.pid, 'run_name': NAME, 'repo': REPO, 'started_at': now(),
                  'auto_stop_after_verified_final_backup': True,
                  'pod_id': read_json(ROOT / 'incoming/pod-binding.json')['pod_id']}
        write_json(STATE / 'launch.json', record)
        print(json.dumps(record), flush=True)
    elif args.worker:
        try:
            worker()
        except Exception as exc:
            write_json(STATE / 'workflow.json', {'state': 'failed_pod_kept_running',
                                                 'error_type': type(exc).__name__, 'heartbeat_at': now()})
            raise
    else:
        p.error('choose --check, --launch, --status or --worker')


if __name__ == '__main__':
    main()
