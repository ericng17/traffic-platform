"""Revalidate quarantined images; acknowledge only after verified bytes and durable API ACK."""
import argparse
import json
import os
from pathlib import Path
import sqlite3
import time

from .backup_bundle import save_json
from .contracts import ImageEvent
from .crawler_transport import Ingress, retry_policy
from .crawler_upload import IsolatedUploader
from .sources import sha256_file


def repair(directory, *, apply=False, limit=32, uploader=None, ingress=None):
    if not 1 <= limit <= 128:
        raise ValueError('REPAIR_LIMIT_INVALID')
    root = Path(directory).resolve()
    with sqlite3.connect((root / 'ledger.sqlite3').as_uri() + ('?mode=rw' if apply else '?mode=ro'),
                         uri=True, timeout=30) as conn:
        conn.row_factory = sqlite3.Row
        config = json.loads(conn.execute('SELECT config FROM settings WHERE id=1').fetchone()[0])
        rows = [dict(row) for row in conn.execute("SELECT * FROM slots WHERE state='quarantined' "
                                                 'ORDER BY slot LIMIT ?', (limit,))]
    report = {'apply': apply, 'collector_id': config['collector_id'], 'selected': len(rows), 'results': []}
    if not apply:
        report['results'] = [{'image_id': row['image_id'], 'state': 'quarantined', 'error': row['error']} for row in rows]
        return report
    uploader = uploader or IsolatedUploader(config['bucket_uri'])
    ingress = ingress or Ingress(os.environ.get('CRAWLER_API_URL', 'http://127.0.0.1:28000'),
                                 os.environ['CRAWLER_API_TOKEN'], 20)
    valid, items = [], []
    for row in rows:
        path = root / 'images' / (row['image_id'] + '.jpg')
        if (path.is_symlink() or not path.is_file() or sha256_file(path) != row['sha256']):
            report['results'].append({'image_id': row['image_id'], 'state': 'quarantined',
                                       'error': 'LOCAL_IMAGE_REPAIR_REQUIRED'})
            continue
        valid.append(row)
        items.append((row['object_key'], path, row['sha256']))
    failures = uploader.put_many_verified(items)
    for row in valid:
        failure = failures[row['object_key']]
        if failure is not None:
            code = retry_policy(failure, 0, {'retry_base_seconds': 5, 'retry_max_seconds': 300})[0]
            report['results'].append({'image_id': row['image_id'], 'state': 'quarantined', 'error': code})
            continue
        event = ImageEvent(image_id=row['image_id'], camera_id=row['camera_id'], captured_at=row['captured_at'],
                           image_uri=config['bucket_uri'] + '/' + row['object_key'], image_sha256=row['sha256'])
        try:
            ingress.send(event)
        except Exception as error:
            code = retry_policy(error, 0, {'retry_base_seconds': 5, 'retry_max_seconds': 300})[0]
            report['results'].append({'image_id': row['image_id'], 'state': 'quarantined', 'error': code})
            continue
        with sqlite3.connect(root / 'ledger.sqlite3', timeout=30) as conn:
            changed = conn.execute("UPDATE slots SET state='accepted',uploaded_at=coalesce(uploaded_at,?),"
                "accepted_at=?,error=NULL,retry_at=0 WHERE image_id=? AND state='quarantined' AND sha256=? "
                'AND object_key=?', (time.time(), time.time(), row['image_id'], row['sha256'], row['object_key'])).rowcount
        report['results'].append({'image_id': row['image_id'], 'state': 'accepted' if changed else 'concurrent_change',
                                   'checksum_verified': True, 'api_ack_verified': True})
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--spool', required=True)
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--limit', type=int, default=32)
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    report = repair(args.spool, apply=args.apply, limit=args.limit)
    Path(args.output).parent.mkdir(parents=True, exist_ok=True)
    save_json(args.output, report)
    print(json.dumps(report))


if __name__ == '__main__':
    main()
