"""Reclaim immutable build Parquet only after matching a checksum-verified operator copy.

The proof is prepared on the operator machine. Source JPEGs, PG, active lake staging,
checkpoints, manifests and pending uploads are never candidates for this command.
"""
import argparse
import fcntl
import hashlib
import json
from pathlib import Path
import re
import shutil


def sha256(path):
    h = hashlib.sha256()
    with open(path, 'rb') as source:
        for block in iter(lambda: source.read(1024**2), b''):
            h.update(block)
    return h.hexdigest()


def reclaim(base, proof, apply=False):
    base = Path(base)
    if (base.is_symlink() or base.name != 'build'
            or not re.fullmatch(r'(history-28-\d{8}|image-inventory-\d{8}-[a-f0-9]{8})', base.parent.name)):
        raise ValueError('REQUIRES_FROZEN_BUILD_CACHE')
    root = base.resolve()
    if sha256(root / 'manifest.json') != proof['manifest_file_sha256']:
        raise ValueError('BUILD_MANIFEST_MISMATCH')
    if json.loads((root / proof['publication']).read_text())['state'] != 'COMMITTED':
        raise ValueError('BUILD_NOT_COMMITTED')
    if not proof.get('operator_copy_verified') or not proof['files']:
        raise ValueError('OPERATOR_COPY_REQUIRED')
    with open(root / '.lock', 'a') as lease:
        fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        selected = []
        # Validate the complete set before deleting any bytes.
        for relative, info in proof['files'].items():
            path = root / relative
            if (Path(relative).parts != ('parts', Path(relative).name) or path.suffix != '.parquet'
                    or path.is_symlink() or not path.resolve().is_relative_to(root)):
                raise ValueError('UNSAFE_BUILD_CACHE_FILE')
            if not path.exists():
                continue  # Repeating a successful cleanup is idempotent.
            if path.stat().st_size != info['bytes'] or sha256(path) != info['sha256']:
                raise ValueError('OPERATOR_COPY_CHECKSUM_MISMATCH')
            selected.append(path)
        report = {'applied': apply, 'files': len(selected), 'bytes': sum(p.stat().st_size for p in selected),
                  'free_before': shutil.disk_usage(root).free,
                  'proof': 'operator copies match remote build bytes; COMMITTED publication retained'}
        if apply:
            for path in selected:
                path.unlink()
        report['free_after'] = shutil.disk_usage(root).free
        return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--base', required=True)
    parser.add_argument('--proof', required=True)
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args()
    print(json.dumps(reclaim(args.base, json.loads(Path(args.proof).read_text()), args.apply)))
