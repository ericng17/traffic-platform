"""Evaluate the approved 28-camera SLO from a read-only crawler ledger; never fetch images."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import subprocess
import time


def collect(policy_path, image='traffic-platform-crawler:gaps-20261218'):
    policy_path = Path(policy_path).resolve()
    info = json.loads(subprocess.check_output(['docker', 'inspect', 'traffic-camera-crawler-crawler-1'], text=True))[0]
    spool = Path(next(m['Source'] for m in info['Mounts'] if m['Destination'] == '/data')) / 'spool'
    args = ['docker', 'run', '--rm', '--network=none', '--read-only', '--memory=256m', '--cpus=0.5',
            '--tmpfs', '/tmp:size=16m,mode=1777', '-v', str(spool) + ':/spool:ro',
            '-v', str(policy_path) + ':/policy.json:ro', '--entrypoint', 'python', image,
            '-m', 'traffic_platform.crawler_audit', '--spool', '/spool', '--last-hours', '24',
            '--policy', '/policy.json', '--output', '/tmp/coverage.json']
    process = subprocess.run(args, capture_output=True, text=True, timeout=120)
    if process.returncode not in (0, 2):
        raise RuntimeError('COVERAGE_AUDIT_PROCESS_FAILED')
    report = json.loads(process.stdout)
    if report['camera_count'] != 28 or report['capture_interval_seconds'] != 13:
        raise ValueError('COVERAGE_AUDIT_SCOPE_MISMATCH')
    if (process.returncode == 2) != (report['acceptance']['state'] == 'FAIL'):
        raise ValueError('COVERAGE_AUDIT_EXIT_STATE_MISMATCH')
    report['policy_sha256'] = hashlib.sha256(policy_path.read_bytes()).hexdigest()
    return report


def record(directory, report):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = directory / 'latest.partial'
    temporary.write_text(json.dumps(report, indent=2))
    temporary.replace(directory / 'latest.json')
    day = datetime.now(timezone.utc).strftime('%Y-%m-%d')
    summary = {key: report[key] for key in ['reported_at', 'start', 'stop', 'camera_count',
        'capture_coverage', 'accepted_coverage', 'unavailable_cameras', 'policy_sha256', 'acceptance']}
    with open(directory / (day + '.jsonl'), 'a') as stream:
        stream.write(json.dumps(summary) + '\n')
    for path in directory.glob('????-??-??.jsonl'):
        if not path.is_symlink() and time.time() - path.stat().st_mtime > 8 * 86400:
            path.unlink()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--policy', default='/opt/traffic-platform/config/coverage-28.json')
    parser.add_argument('--output-dir', default='/var/lib/traffic-camera-coverage')
    args = parser.parse_args()
    report = collect(args.policy)
    record(args.output_dir, report)
    # A genuine SLO FAIL is recorded and alerted; it is not a failed monitoring process.
    print(json.dumps({'state': report['acceptance']['state'], 'unavailable_cameras': report['unavailable_cameras']}))
