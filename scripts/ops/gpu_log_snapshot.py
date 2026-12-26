#!/usr/bin/env python3
"""Read a forced-command SSH log endpoint; publish only a bounded, redacted snapshot."""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile


def redact(value):
    value = re.sub(r'postgres(?:ql)?://[^\s\"<>]+', 'postgresql://[redacted]', value)
    value = re.sub(r'hf_[A-Za-z0-9]{8,}', '[redacted HF token]', value)
    value = re.sub(r'(?i)(Bearer\s+)[A-Za-z0-9._~+/-]+=*', r'\1[redacted]', value)
    value = re.sub(r'(?i)((?:token|password|secret|credential|signature)=)[^&\s\"<>]+', r'\1[redacted]', value)
    return value


def atomic(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, mode='w', delete=False) as stream:
        json.dump(value, stream, ensure_ascii=False, allow_nan=False)
        stream.write('\n')
        stream.flush()
        os.fsync(stream.fileno())
        temporary = Path(stream.name)
    temporary.chmod(0o644)
    temporary.replace(path)


def snapshot(config):
    if (not re.fullmatch(r'[A-Za-z0-9.-]+', config['host']) or not 1 <= config['port'] <= 65535
            or not re.fullmatch(r'[A-Za-z0-9_-]+', config['user'])):
        raise ValueError('INVALID_LOG_ENDPOINT')
    fetched = datetime.now(timezone.utc).isoformat()
    command = ['ssh', '-F', '/dev/null', '-i', config['key'], '-p', str(config['port']),
               '-o', 'IdentitiesOnly=yes', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=8',
               '-o', 'ServerAliveInterval=5', '-o', 'ServerAliveCountMax=1',
               '-o', 'StrictHostKeyChecking=yes', '-o', 'UserKnownHostsFile=' + config['known_hosts'],
               config['user'] + '@' + config['host']]
    try:
        result = subprocess.run(command, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=18)
        if result.returncode:
            raise RuntimeError('GPU_SSH_READ_FAILED')
        if len(result.stdout) > 600_000:
            raise ValueError('GPU_LOG_SNAPSHOT_TOO_LARGE')
        data = json.loads(result.stdout)
        worker = data['worker']
        keep = ('worker_id', 'phase', 'heartbeat_at', 'last_batch', 'last_batch_at', 'restarts', 'last_error',
                'last_progress', 'last_progress_at')
        value = {'state': 'ok', 'fetched_at': fetched,
                 'worker': {k: worker[k] for k in keep if k in worker}, 'log': redact(data['log'][-131072:])}
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        value = {'state': 'error', 'fetched_at': fetched, 'error': type(error).__name__ + ': không đọc được log GPU'}
    atomic(config['output'], value)
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', required=True)
    args = parser.parse_args()
    result = snapshot(json.loads(Path(args.config).read_text()))
    print(json.dumps({'state': result['state'], 'fetched_at': result['fetched_at']}))


if __name__ == '__main__':
    main()
