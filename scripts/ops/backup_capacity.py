"""Pre-backup capacity check; optionally reclaim only old, unused Docker build cache."""
import argparse
import fcntl
import json
from pathlib import Path
import subprocess

from traffic_platform.backup_cli import capacity_status, load_config


def check(config, reclaim=False, runner=subprocess.run):
    work = Path(config['work_dir'])
    with open(work / 'job.lock', 'a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        before = capacity_status(config, work)
        attempted = reclaim and before['headroom_bytes'] < 512 * 1024**2
        if attempted:
            runner(['docker', 'builder', 'prune', '--force', '--filter', 'until=24h',
                    '--keep-storage', '1GB'], check=True, capture_output=True, text=True, timeout=180)
        after = capacity_status(config, work)
    return {'before': before, 'after': after, 'build_cache_reclaim_attempted': attempted,
            'scope': 'unused build cache older than 24h; no image, volume or source-data deletion',
            'state': 'PASS' if after['sufficient'] else 'BLOCKED_CAPACITY'}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', default='/opt/traffic-platform/config/backup-hf.json')
    parser.add_argument('--reclaim-build-cache', action='store_true')
    args = parser.parse_args()
    report = check(load_config(args.config), args.reclaim_build_cache)
    print(json.dumps(report))
    if report['state'] != 'PASS':
        raise SystemExit(2)
