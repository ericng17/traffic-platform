"""Inspect disk; optionally remove only the crawler's disposable HF/Xet cache.

Never prunes Docker volumes, image rollback tags, pending JPEGs, catalog files or backups.
Run on the Docker host. Default is read-only. --clear-hf-cache --apply briefly stops
the crawler and restores its previous running state even when maintenance fails.
"""

import argparse
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess


def inspect_container(name):
    return json.loads(subprocess.check_output(['docker', 'inspect', name], text=True))[0]


def tree_bytes(path):
    return sum(file.stat().st_size for file in path.rglob('*') if file.is_file() and not file.is_symlink())


def maintain(name, apply=False, clear_hf_cache=False):
    info = inspect_container(name)
    labels = info['Config'].get('Labels') or {}
    if labels.get('com.docker.compose.service') != 'crawler':
        raise ValueError('MAINTENANCE_REQUIRES_CRAWLER_CONTAINER')
    root = Path(next(mount['Source'] for mount in info['Mounts'] if mount['Destination'] == '/data')).resolve()
    candidate = root / 'hf' / 'xet'
    if candidate.is_symlink() or not candidate.resolve().is_relative_to(root):
        raise ValueError('UNSAFE_CRAWLER_CACHE_PATH')
    before = shutil.disk_usage(root).free
    report = {'container': name, 'free_bytes_before': before,
              'hf_xet_cache_bytes': tree_bytes(candidate) if candidate.exists() else 0,
              'applied': bool(apply and clear_hf_cache)}
    if apply and clear_hf_cache:
        running = info['State']['Running']
        try:
            if running:
                subprocess.run(['docker', 'stop', '--time', '30', info['Id']], check=True,
                               stdout=subprocess.DEVNULL)
            if candidate.exists():
                shutil.rmtree(candidate)
            ledger = root / 'spool' / 'ledger.sqlite3'
            if ledger.exists():
                with sqlite3.connect(ledger, timeout=10) as conn:
                    report['wal_checkpoint'] = list(conn.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone())
        finally:
            if running:
                subprocess.run(['docker', 'start', info['Id']], check=True, stdout=subprocess.DEVNULL)
    report['free_bytes_after'] = shutil.disk_usage(root).free
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--container', default='traffic-camera-crawler-crawler-1')
    parser.add_argument('--clear-hf-cache', action='store_true')
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args()
    print(json.dumps(maintain(args.container, args.apply, args.clear_hf_cache)))


if __name__ == '__main__':
    main()
