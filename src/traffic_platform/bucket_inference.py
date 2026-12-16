"""Continuous, resumable HF Bucket inference; one durable workspace per GPU shard."""

import argparse
import fcntl
import json
import logging
import re
import signal
import sqlite3
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq

from .contracts import ImageEvent, canonical, digest
from .sources import SourceCache, sha256_file
from .worker import YoloDetector, detector_policy

LOG = logging.getLogger(__name__)
NAME = re.compile(r'(?P<day>\d{8})_(?P<clock>\d{6})_(?P<micro>\d{6})(?:_[a-f0-9]{8})?\.jpg')
SCHEMA = """
CREATE TABLE IF NOT EXISTS identity(value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS state(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS images(
 image_id TEXT PRIMARY KEY,path TEXT UNIQUE NOT NULL,camera_id TEXT NOT NULL,captured_at TEXT NOT NULL,
 xet_hash TEXT NOT NULL,bytes INTEGER NOT NULL,status TEXT NOT NULL DEFAULT 'pending',
 attempts INTEGER NOT NULL DEFAULT 0,retry_at REAL NOT NULL DEFAULT 0,result TEXT,export_batch TEXT
);
CREATE INDEX IF NOT EXISTS pending ON images(status,retry_at,captured_at);
CREATE TABLE IF NOT EXISTS source_alerts(path TEXT,code TEXT,detail TEXT,PRIMARY KEY(path,code));
CREATE TABLE IF NOT EXISTS outputs(batch_id TEXT PRIMARY KEY,path TEXT NOT NULL,sha256 TEXT NOT NULL,rows INTEGER);
"""
OUTPUT_SCHEMA = pa.schema([
    ('source_image_id', pa.string()), ('camera_id', pa.string()),
    ('observed_at', pa.timestamp('us', tz='UTC')), ('image_uri', pa.string()),
    ('image_sha256', pa.string()), ('source_xet_hash', pa.string()), ('detector_id', pa.string()),
    ('count_2wheel', pa.int64()), ('count_bus', pa.int64()), ('count_car', pa.int64()),
    ('count_truck', pa.int64()), ('status', pa.string()), ('error_code', pa.string()),
    ('max_det_reached', pa.bool_()),
])


def write_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + '.partial')
    with temporary.open('w') as stream:
        json.dump(value, stream, indent=2, ensure_ascii=False, allow_nan=False)
        stream.write('\n')
        stream.flush()
        import os
        os.fsync(stream.fileno())
    temporary.replace(path)


def load_job(path):
    path = Path(path).resolve()
    config = json.loads(path.read_text())
    root = path.parent
    if config.get('schema_version') != 1 or not re.fullmatch(r'[\w.-]+/[\w.-]+', config['bucket']):
        raise ValueError('BUCKET_JOB_INVALID')
    policy_path = (root / config['detector_config']).resolve()
    cohort_path = (root / config['cohort']).resolve()
    policy, artifacts, roi, nodes = detector_policy(policy_path, cohort_path)
    if config['shards'] < 1 or config['shards'] > len(nodes):
        raise ValueError('BUCKET_SHARD_COUNT_INVALID')
    if (not 1 <= config['batch_size'] <= 128 or config['queue_max_rows'] < config['batch_size']
            or config['poll_seconds'] < 5 or config['reconcile_seconds'] < config['poll_seconds']
            or config['max_image_bytes'] > 5 * 1024**2 or config['max_image_bytes'] < 1
            or config['max_source_attempts'] < 1 or not 1 <= config.get('hot_hours', 3) <= 48
            or not 1 <= config.get('full_prefixes_per_cycle', 2) <= len(nodes)):
        raise ValueError('BUCKET_RESOURCE_LIMITS_INVALID')
    ZoneInfo(config['timezone'])
    identity = digest({'job': config, 'policy': policy, 'cohort_sha256': sha256_file(cohort_path),
                       'runner_sha256': sha256_file(__file__)})
    return config, policy_path, cohort_path, nodes, identity


def image_record(bucket, item, cameras, local_timezone):
    path = item.path
    fields = path.split('/')
    if len(fields) != 2 or fields[0] not in cameras or '..' in fields:
        raise ValueError('BUCKET_IMAGE_PATH_INVALID')
    match = NAME.fullmatch(fields[1])
    if not match or not re.fullmatch(r'[a-f0-9]{64}', item.xet_hash) or item.size < 1:
        raise ValueError('BUCKET_IMAGE_METADATA_INVALID')
    captured = datetime.strptime(''.join(match.group(k) for k in ('day', 'clock', 'micro')),
                                 '%Y%m%d%H%M%S%f').replace(tzinfo=ZoneInfo(local_timezone))
    uri = f'hf://buckets/{bucket}/{path}'
    return {'image_id': digest([uri, item.xet_hash]), 'path': path, 'camera_id': fields[0],
            'captured_at': captured.astimezone(timezone.utc).isoformat(),
            'xet_hash': item.xet_hash, 'bytes': item.size}


class Ledger:
    def __init__(self, directory, identity):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.directory / 'checkpoint.sqlite', timeout=30)
        self.db.row_factory = sqlite3.Row
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.executescript(SCHEMA)
        stored = self.db.execute('SELECT value FROM identity').fetchone()
        if stored and stored[0] != identity:
            self.db.close()
            raise ValueError('BUCKET_WORKSPACE_IDENTITY_CHANGED')
        if not stored:
            with self.db:
                self.db.execute('INSERT INTO identity VALUES(?)', (identity,))

    def close(self):
        self.db.close()

    def get(self, key, default=None):
        row = self.db.execute('SELECT value FROM state WHERE key=?', (key,)).fetchone()
        return json.loads(row[0]) if row else default

    def put(self, key, value):
        with self.db:
            self.db.execute('INSERT OR REPLACE INTO state VALUES(?,?)', (key, canonical(value)))

    def pending_count(self):
        return self.db.execute("SELECT COUNT(*) FROM images WHERE status='pending'").fetchone()[0]

    def register(self, row):
        old = self.db.execute('SELECT image_id FROM images WHERE path=?', (row['path'],)).fetchone()
        if old:
            if old[0] != row['image_id']:
                self.alert(row['path'], 'SOURCE_OBJECT_CHANGED', row['xet_hash'])
            return False
        with self.db:
            self.db.execute('INSERT INTO images(image_id,path,camera_id,captured_at,xet_hash,bytes) '
                            'VALUES(:image_id,:path,:camera_id,:captured_at,:xet_hash,:bytes)', row)
        return True

    def alert(self, path, code, detail):
        with self.db:
            self.db.execute('INSERT OR REPLACE INTO source_alerts VALUES(?,?,?)', (path, code, str(detail)[:500]))

    def pending(self, limit):
        return [dict(row) for row in self.db.execute("SELECT * FROM images WHERE status='pending' AND retry_at<=? "
                                                    'ORDER BY captured_at,image_id LIMIT ?', (time.time(), limit))]

    def commit_results(self, results):
        with self.db:
            for row, result in results:
                self.db.execute('UPDATE images SET status=?,result=? WHERE image_id=? AND status=\'pending\'',
                                (result['status'], canonical(result), row['image_id']))

    def retry(self, rows, error):
        with self.db:
            for row in rows:
                attempts = row['attempts'] + 1
                self.db.execute('UPDATE images SET attempts=?,retry_at=? WHERE image_id=?',
                                (attempts, time.time() + min(900, 2**min(attempts, 9)), row['image_id']))
        LOG.warning('Retryable batch failure: %s', type(error).__name__)

    def export(self, chunk=5000):
        while True:
            rows = self.db.execute("SELECT image_id,result FROM images WHERE status IN ('ok','error') "
                                   'AND export_batch IS NULL ORDER BY image_id LIMIT ?', (chunk,)).fetchall()
            if not rows:
                break
            batch = digest([row['image_id'] for row in rows])
            relative = f'counts/{batch}.parquet'
            target = self.directory / relative
            target.parent.mkdir(exist_ok=True)
            values = [json.loads(row['result']) for row in rows]
            for value in values:
                value['observed_at'] = datetime.fromisoformat(value['observed_at'])
            temporary = target.with_suffix('.partial')
            pq.write_table(pa.Table.from_pylist(values, schema=OUTPUT_SCHEMA), temporary, compression='zstd')
            with temporary.open('rb') as stream:
                import os
                os.fsync(stream.fileno())
            temporary.replace(target)
            checksum = sha256_file(target)
            with self.db:
                self.db.execute('INSERT INTO outputs VALUES(?,?,?,?)', (batch, relative, checksum, len(rows)))
                self.db.executemany('UPDATE images SET export_batch=? WHERE image_id=?',
                                    [(batch, row['image_id']) for row in rows])
        outputs = [dict(row) for row in self.db.execute('SELECT * FROM outputs ORDER BY batch_id')]
        for output in outputs:
            if sha256_file(self.directory / output['path']) != output['sha256']:
                raise ValueError('COMMITTED_OUTPUT_MISSING_OR_CORRUPT')
        write_json(self.directory / 'committed_outputs.json', {'schema_version': 1, 'parts': outputs})
        return outputs

    def status(self):
        counts = dict(self.db.execute('SELECT status,COUNT(*) FROM images GROUP BY status').fetchall())
        return {'images': counts, 'source_alerts': self.db.execute('SELECT COUNT(*) FROM source_alerts').fetchone()[0],
                'exported_images': self.db.execute('SELECT COALESCE(SUM(rows),0) FROM outputs').fetchone()[0],
                'last_hot_scan': self.get('last_hot_scan'), 'last_full_scan': self.get('last_full_scan'),
                'gpu_runtime_available': self.get('gpu_runtime_available', False),
                'discovery_error': self.get('discovery_error'), 'gpu_inference_verified': self.get('gpu_verified', False)}


class Scanner:
    def __init__(self, job, cameras, ledger, api):
        self.job, self.cameras, self.ledger, self.api = job, cameras, ledger, api

    def scan_prefix(self, prefix):
        queued = self.ledger.pending_count()
        for item in self.api.list_bucket_tree(self.job['bucket'], prefix=prefix, recursive=True):
            if getattr(item, 'type', None) != 'file' or not item.path.lower().endswith('.jpg'):
                continue
            if queued >= self.job['queue_max_rows']:
                return False
            try:
                row = image_record(self.job['bucket'], item, self.cameras, self.job['timezone'])
            except ValueError as error:
                self.ledger.alert(item.path, 'INVALID_SOURCE_PATH', error)
                continue
            queued += int(self.ledger.register(row))
        return True

    def cycle(self, today=None):
        zone = ZoneInfo(self.job['timezone'])
        moment = (datetime.now(zone) if today is None else
                  datetime.combine(today, datetime.min.time(), tzinfo=zone))
        # Revisit recent hours, including the previous day at midnight. The full pass catches older uploads.
        hot = [f'{camera}/{(moment-timedelta(hours=hour)).strftime("%Y%m%d_%H")}'
               for camera in self.cameras for hour in range(self.job.get('hot_hours', 3))]
        cursor = self.ledger.get('hot_cursor', 0) % len(hot)
        for offset in range(len(hot)):
            index = (cursor + offset) % len(hot)
            if not self.scan_prefix(hot[index]):
                self.ledger.put('hot_cursor', index)
                return
        self.ledger.put('hot_cursor', 0)
        self.ledger.put('last_hot_scan', datetime.now(timezone.utc).isoformat())
        if time.time() - self.ledger.get('last_full_epoch', 0) < self.job['reconcile_seconds']:
            return
        # Persist traversal progress. A late upload to an already scanned prefix is found next full pass.
        cursor = self.ledger.get('full_cursor', 0)
        for index in range(cursor, len(self.cameras)):
            camera = self.cameras[index]
            if not self.scan_prefix(f'{camera}/'):
                self.ledger.put('full_cursor', index)
                return
            self.ledger.put('full_cursor', index + 1)
            if index + 1 < len(self.cameras) and index + 1 - cursor >= self.job.get('full_prefixes_per_cycle', 2):
                return
        self.ledger.put('full_cursor', 0)
        self.ledger.put('last_full_epoch', time.time())
        self.ledger.put('last_full_scan', datetime.now(timezone.utc).isoformat())


def result_row(job, detector, row, counts=None, saturated=False, checksum=None, error=None):
    return {'source_image_id': row['image_id'], 'camera_id': row['camera_id'],
            'observed_at': row['captured_at'], 'image_uri': f'hf://buckets/{job["bucket"]}/{row["path"]}',
            'image_sha256': checksum, 'source_xet_hash': row['xet_hash'], 'detector_id': detector.detector_id,
            **dict(zip(('count_2wheel', 'count_bus', 'count_car', 'count_truck'), counts or [None]*4)),
            'status': 'error' if error else 'ok', 'error_code': str(error)[:500] if error else None,
            'max_det_reached': bool(saturated)}


class BucketReader:
    def __init__(self, job, directory, api):
        self.job, self.directory, self.api = job, Path(directory), api
        self.directory.mkdir(parents=True, exist_ok=True)
        self.cache = SourceCache(self.directory, max_bytes=job['batch_size'] * job['max_image_bytes'])

    def read(self, rows):
        from huggingface_hub._buckets import BucketFile
        files, paths = [], []
        try:
            for row in rows:
                if row['bytes'] > self.job['max_image_bytes']:
                    continue
                target = self.directory / (row['image_id'] + '.jpg')
                info = BucketFile(type='file', path=row['path'], size=row['bytes'], xetHash=row['xet_hash'])
                files.append((info, target))
                paths.append(target)
            # The SDK reconstructs these exact Xet hashes; it does not resolve a mutable path to latest bytes.
            self.api.download_bucket_files(self.job['bucket'], files, raise_on_missing_files=True)
            decoded = []
            for row in rows:
                if row['bytes'] > self.job['max_image_bytes']:
                    decoded.append((row, None, None, 'IMAGE_BYTES_EXCEED_WORKER_BUDGET'))
                    continue
                target = self.directory / (row['image_id'] + '.jpg')
                if target.stat().st_size != row['bytes']:
                    raise ValueError('BUCKET_DOWNLOADED_SIZE_MISMATCH')
                checksum = sha256_file(target)
                event = ImageEvent(image_id=row['image_id'], camera_id=row['camera_id'],
                                   captured_at=row['captured_at'], image_uri=str(target), image_sha256=checksum)
                try:
                    decoded.append((row, event, self.cache.image(event), None))
                except ValueError as error:
                    decoded.append((row, event, None, str(error)))
            return decoded
        finally:
            for target in paths:
                target.unlink(missing_ok=True)


def process_batch(job, ledger, reader, detector, batch_size):
    detector.last_batch_inferred = 0
    rows = ledger.pending(batch_size)
    if not rows:
        return 0
    try:
        decoded = reader.read(rows)
    except Exception as error:
        exhausted = [row for row in rows if row['attempts'] + 1 >= job['max_source_attempts']]
        retryable = [row for row in rows if row not in exhausted]
        ledger.commit_results([(row, result_row(job, detector, row, error='SOURCE_READ_FAILED:' + type(error).__name__))
                               for row in exhausted])
        ledger.retry(retryable, error)
        return 0
    good = [(row, event, image) for row, event, image, error in decoded if error is None]
    results = [(row, result_row(job, detector, row, checksum=event.image_sha256 if event else None, error=error))
               for row, event, _, error in decoded if error is not None]
    if good:
        # GPU exceptions leave the whole batch pending. No CPU fallback or silent count substitution.
        predictions = detector.predict_images([item[1] for item in good], [item[2] for item in good])
        if len(predictions) != len(good):
            raise ValueError('BUCKET_DETECTOR_CARDINALITY')
        for (row, event, _), (counts, saturated) in zip(good, predictions):
            if len(counts) != 4 or any(type(n) is not int or n < 0 for n in counts):
                raise ValueError('BUCKET_DETECTOR_COUNTS_INVALID')
            results.append((row, result_row(job, detector, row, counts, saturated, event.image_sha256)))
    ledger.commit_results(results)
    detector.last_batch_inferred = len(good)
    return len(results)


@contextmanager
def exclusive(directory):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / '.runner.lock').open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError('BUCKET_SHARD_ALREADY_RUNNING') from None
        yield


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['preflight', 'watch', 'status', 'export'])
    parser.add_argument('--config', default='config/inference-138.json')
    parser.add_argument('--shard-index', type=int, default=0)
    parser.add_argument('--workdir', type=Path, default=Path('data/inference-138'))
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    job, policy, cohort, nodes, identity = load_job(args.config)
    if not 0 <= args.shard_index < job['shards']:
        raise ValueError('BUCKET_SHARD_INDEX_INVALID')
    cameras = nodes[args.shard_index::job['shards']]
    workspace = args.workdir / f'shard-{args.shard_index:02d}'
    if args.command == 'preflight':
        print(json.dumps({'passed': True, 'camera_count': len(nodes), 'shards': job['shards'],
                          'shard_camera_count': len(cameras), 'job_id': identity, 'gpu_verified': False,
                          'source_listing_verified': False, 'mode': 'continuous_bucket_watch'}))
        return
    if args.command == 'status':
        ledger = Ledger(workspace, digest([identity, args.shard_index]))
        print(json.dumps(ledger.status(), indent=2))
        ledger.close()
        return
    with exclusive(workspace):
        ledger = Ledger(workspace, digest([identity, args.shard_index]))
        try:
            if args.command == 'export':
                print(json.dumps(ledger.export(), indent=2))
                return
            from huggingface_hub import HfApi
            detector = YoloDetector(policy, cohort)
            runtime = digest({'job_id': identity, 'shard': args.shard_index,
                              'detector_id': detector.detector_id})
            previous = ledger.get('runtime_id')
            if previous is not None and previous != runtime:
                raise ValueError('BUCKET_RESUME_GPU_RUNTIME_CHANGED')
            ledger.put('runtime_id', runtime)
            ledger.put('gpu_runtime_available', True)
            write_json(workspace / 'detector-runtime.json', detector.runtime_report)
            ledger.export()
            stopped = threading.Event()
            for sig in (signal.SIGINT, signal.SIGTERM):
                signal.signal(sig, lambda *_: stopped.set())

            def discover():
                scanner_ledger = Ledger(workspace, digest([identity, args.shard_index]))
                scanner = Scanner(job, cameras, scanner_ledger, HfApi())
                try:
                    while not stopped.is_set():
                        try:
                            scanner.cycle()
                            scanner_ledger.put('discovery_error', None)
                        except Exception as error:
                            scanner_ledger.put('discovery_error', type(error).__name__)
                            LOG.exception('Bucket discovery failed; will retry')
                        stopped.wait(job['poll_seconds'])
                finally:
                    scanner_ledger.close()

            thread = threading.Thread(target=discover, daemon=True)
            thread.start()
            reader = BucketReader(job, workspace / 'cache', HfApi())
            last_export = time.monotonic()
            try:
                while not stopped.is_set():
                    processed = process_batch(job, ledger, reader, detector, job['batch_size'])
                    if detector.last_batch_inferred and not ledger.get('gpu_verified', False):
                        ledger.put('gpu_verified', True)
                    if time.monotonic() - last_export >= 60:
                        ledger.export()
                        write_json(workspace / 'status.json', ledger.status())
                        last_export = time.monotonic()
                    if not processed:
                        stopped.wait(1)
            finally:
                stopped.set()
                thread.join(timeout=10)
                ledger.export()
                write_json(workspace / 'status.json', ledger.status())
        finally:
            ledger.close()


if __name__ == '__main__':
    main()
