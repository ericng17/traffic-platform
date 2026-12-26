"""Run a replaceable GPU worker with bounded logs and a graceful drain marker."""

import argparse
from contextlib import contextmanager
import fcntl
import json
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import re
import shlex
import signal
import subprocess
import sys
import threading
import time

from .backup_bundle import save_json


def load_config(path):
    config = json.loads(Path(path).read_text())
    if not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', config['worker_id']):
        raise ValueError('INVALID_POOL_WORKER_ID')
    if not re.fullmatch(r'[a-f0-9]{64}', config['detector_id']):
        raise ValueError('POOL_REQUIRES_PINNED_DETECTOR_ID')
    if not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', config['group_suffix']):
        raise ValueError('INVALID_POOL_GROUP_SUFFIX')
    if (not 1 <= config['batch_size'] <= 256 or not 1 <= config['download_workers'] <= 16
            or config.get('max_run_seconds', 0) < 0):
        raise ValueError('INVALID_POOL_WORKER_LIMITS')
    if config['cache_max_bytes'] < config['batch_size'] * 5 * 1024**2:
        raise ValueError('POOL_CACHE_MUST_FIT_BATCH')
    if not Path(config['root']).is_absolute():
        raise ValueError('POOL_ROOT_REQUIRES_ABSOLUTE_PATH')
    root = Path(config['root']).resolve()
    state = Path(config['state']).resolve()
    if not root.is_absolute() or not state.is_relative_to(root / '.workers'):
        raise ValueError('POOL_STATE_OUTSIDE_WORKER_ROOT')
    return config


def worker_command(config):
    command = [str(Path(config['root']) / '.venv/bin/python'), '-m', 'traffic_platform.cli', 'worker',
               '--detector-config', 'config/detector-28.json', '--cohort', 'config/cameras/cohort-28.json',
               '--batch-size', str(config['batch_size']), '--download-workers', str(config['download_workers']),
               '--cache-max-bytes', str(config['cache_max_bytes']), '--cache', config['state'] + '/images',
               '--detector-report-output', config['state'] + '/detector-runtime.json',
               '--expected-detector-id', config['detector_id'], '--group-suffix', config['group_suffix'],
               '--worker-id', config['worker_id']]
    if config.get('start_at'):
        command += ['--start-at', config['start_at'], '--captured-after', config['start_at']]
    return command


def environment(config):
    env = dict(os.environ)
    for line in Path(config['env_file']).read_text().splitlines():
        line = line.strip()
        if not line or line.startswith('#'):
            continue
        key, separator, value = line.partition('=')
        if not separator or key not in ('DATABASE_URL', 'KAFKA_SERVERS', 'HF_TOKEN', 'LANE'):
            raise ValueError('UNEXPECTED_POOL_ENVIRONMENT_FIELD')
        parts = shlex.split(value, comments=True)
        if len(parts) > 1:
            raise ValueError('INVALID_POOL_ENVIRONMENT_VALUE')
        env[key] = parts[0] if parts else ''
    if env.get('LANE') != 'live' or not env.get('DATABASE_URL') or not env.get('KAFKA_SERVERS'):
        raise ValueError('POOL_LIVE_CONNECTION_SETTINGS_REQUIRED')
    env.update(CUDA_VISIBLE_DEVICES=str(config['gpu']), OMP_NUM_THREADS='2', PYTHONUNBUFFERED='1',
               HF_HOME=config['state'] + '/hf', HF_XET_CHUNK_CACHE_SIZE_BYTES='0',
               HF_XET_SHARD_CACHE_SIZE_LIMIT='67108864', HF_HUB_DOWNLOAD_TIMEOUT='30',
               HF_HUB_DISABLE_PROGRESS_BARS='1', YOLO_CONFIG_DIR=config['state'] + '/ultralytics')
    return env


@contextmanager
def lease(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('a') as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError('POOL_WORKER_ALREADY_RUNNING') from None
        yield


def tunnel(config):
    folder = Path(config['root']) / '.secrets'
    socket = folder / 'vps.sock'
    with (folder / 'tunnel.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        options = ['ssh', '-F', '/dev/null', '-S', str(socket), '-p', str(config['vps_port']),
                   '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=8', '-o', 'StrictHostKeyChecking=yes',
                   '-o', 'UserKnownHostsFile=' + str(folder / 'vps-known-hosts')]
        checked = subprocess.run(options + ['-O', 'check', config['vps_target']], capture_output=True, timeout=12)
        if checked.returncode == 0:
            return
        # The host lease prevents another worker from replacing this control socket.
        # A dead SSH master can leave its socket behind after a VPS or pod restart.
        if socket.is_socket():
            socket.unlink()
        subprocess.run(options + ['-i', str(folder / 'vps_ed25519'), '-o', 'IdentitiesOnly=yes',
                                  '-o', 'ExitOnForwardFailure=yes', '-o', 'ServerAliveInterval=15',
                                  '-o', 'ServerAliveCountMax=3', '-M', '-N', '-f',
                                  '-L', '127.0.0.1:29092:127.0.0.1:29092',
                                  '-L', '127.0.0.1:56432:127.0.0.1:56432', config['vps_target']],
                       check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=15)


def status(config):
    path = Path(config['state']) / 'status.json'
    report = json.loads(path.read_text()) if path.exists() else {'phase': 'not_started'}
    running = False
    try:
        command = Path(f"/proc/{int(report['pid'])}/cmdline").read_bytes()
        running = (b'traffic_platform.gpu_agent' in command and b'watch' in command
                   and report.get('worker_id') == config['worker_id'])
    except (OSError, KeyError, ValueError):
        pass
    return {**report, 'process_running': running,
            'heartbeat_fresh': time.time() - report.get('heartbeat_at', 0) < 20}


@contextmanager
def stop_signals(stop):
    previous = {name: signal.signal(name, lambda *_: stop.set()) for name in (signal.SIGINT, signal.SIGTERM)}
    try:
        yield
    finally:
        for name, handler in previous.items():
            signal.signal(name, handler)


def watch(config):
    state = Path(config['state'])
    state.mkdir(parents=True, exist_ok=True)
    stop = threading.Event()
    marker = state / 'drain'
    marker.unlink(missing_ok=True)
    report = {'worker_id': config['worker_id'], 'pid': os.getpid(), 'detector_id': config['detector_id'],
              'consumer_group': f"yolo-live-{config['detector_id']}-{config['group_suffix']}",
              'started_at': time.time(), 'phase': 'starting', 'restarts': 0, 'child_pid': None}
    logger = logging.getLogger('traffic28.worker.' + config['worker_id'])
    logger.setLevel(logging.INFO)
    handler = RotatingFileHandler(state / 'worker.log', maxBytes=5 * 1024**2, backupCount=2)
    logger.addHandler(handler)
    logger.propagate = False
    child = None
    reader = None
    draining_at = None
    retry_at = 0
    next_tunnel_check = 0
    with lease(state / 'worker.lock'), stop_signals(stop):
        try:
            while True:
                now = time.time()
                limit = config.get('max_run_seconds', 0)
                if marker.exists() or limit and now - report['started_at'] >= limit:
                    stop.set()
                if stop.is_set() and child is not None and child.poll() is None:
                    if draining_at is None:
                        draining_at = now
                        report['phase'] = 'draining'
                        child.terminate()
                    elif now - draining_at > 180:
                        child.kill()
                        report['forced_stop'] = True
                if child is not None and child.poll() is not None:
                    report['last_exit_code'] = child.wait()
                    if reader:
                        reader.join(timeout=5)
                    child = None
                    report['child_pid'] = None
                    if stop.is_set():
                        break
                    report['restarts'] += 1
                    retry_at = now + min(60, 2 ** min(report['restarts'], 6))
                    report['phase'] = 'retrying'
                if stop.is_set() and child is None:
                    break
                if not stop.is_set() and child is not None and now >= next_tunnel_check:
                    try:
                        tunnel(config)
                        report['phase'] = 'running'
                        report.pop('last_error', None)
                    except (OSError, subprocess.SubprocessError, ValueError) as error:
                        report.update(phase='reconnecting', last_error=type(error).__name__)
                    next_tunnel_check = now + 15
                if child is None and now >= retry_at:
                    try:
                        tunnel(config)
                        child = subprocess.Popen(worker_command(config), cwd=config['root'], env=environment(config),
                                                 stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
                        report.update(phase='running', child_pid=child.pid)
                        next_tunnel_check = now + 15
                        def read_output(process):
                            for line in process.stdout:
                                logger.info(line.rstrip())
                                try:
                                    batch = json.loads(line)
                                    if isinstance(batch, dict) and batch.get('stage') == 'yolo':
                                        report['last_batch'] = batch
                                        report['last_batch_at'] = time.time()
                                    elif isinstance(batch, dict) and batch.get('stage') == 'worker_progress':
                                        report['last_progress'] = batch
                                        report['last_progress_at'] = time.time()
                                except ValueError:
                                    pass
                        reader = threading.Thread(target=read_output, args=(child,), daemon=True)
                        reader.start()
                    except (OSError, subprocess.SubprocessError, ValueError) as error:
                        report.update(phase='connection_error', last_error=type(error).__name__)
                        retry_at = now + 15
                report['heartbeat_at'] = now
                save_json(state / 'status.json', dict(report))
                stop.wait(2) if not stop.is_set() else time.sleep(.2)
        finally:
            if child is not None and child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=180)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait(timeout=10)
                    report['forced_stop'] = True
            report.update(phase='stopped', child_pid=None, heartbeat_at=time.time(),
                          drained=not report.get('forced_stop') and report.get('last_exit_code', 0) == 0)
            save_json(state / 'status.json', dict(report))
            handler.close()
            logger.removeHandler(handler)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=('start', 'watch', 'drain', 'status'))
    parser.add_argument('--config', required=True)
    args = parser.parse_args()
    config = load_config(args.config)
    if args.command == 'watch':
        watch(config)
    elif args.command == 'start':
        if status(config)['process_running']:
            raise ValueError('POOL_WORKER_ALREADY_RUNNING')
        state = Path(config['state'])
        state.mkdir(parents=True, exist_ok=True)
        (state / 'drain').unlink(missing_ok=True)
        session = 'traffic28-' + config['worker_id']
        command = shlex.join([sys.executable, '-m', 'traffic_platform.gpu_agent', 'watch', '--config',
                              str(Path(args.config).resolve())])
        subprocess.run(['tmux', 'new-session', '-d', '-s', session,
                        'cd ' + shlex.quote(config['root']) + ' && exec ' + command], check=True)
        print(json.dumps({'started': True, 'session': session}))
    elif args.command == 'drain':
        state = Path(config['state'])
        state.mkdir(parents=True, exist_ok=True)
        (state / 'drain').touch()
        deadline = time.monotonic() + 200
        while status(config)['process_running']:
            if time.monotonic() >= deadline:
                raise TimeoutError('POOL_DRAIN_TIMEOUT')
            time.sleep(1)
        print(json.dumps(status(config)))
    else:
        print(json.dumps(status(config)))


if __name__ == '__main__':
    main()
