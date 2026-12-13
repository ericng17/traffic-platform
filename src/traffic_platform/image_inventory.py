"""Reconcile frozen source manifests with original per-image counts, never image bytes."""

import fcntl
import json
import re
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .contracts import ImageEvent, canonical, digest, utc
from .lake_service import IMAGE_SCHEMA
from .sources import sha256_file

INDEX_SCHEMA = pa.schema([
    ('image_id', pa.string()), ('camera_id', pa.string()), ('captured_at', pa.timestamp('us', tz='UTC')),
    ('image_uri', pa.string()), ('image_sha256', pa.string()), ('row_index', pa.int64()), ('image_column', pa.string()),
    ('checksum_origin', pa.string()), ('expected_bytes', pa.int64()), ('count_run_id', pa.string()),
    ('count_file_row', pa.int64()), ('counts', pa.list_(pa.int64())), ('status', pa.string()),
    ('error', pa.string()), ('max_det_reached', pa.bool_()), ('record_sha256', pa.string()),
])
SQLITE_SCHEMA = """
CREATE TABLE IF NOT EXISTS identity(value TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS progress(kind TEXT,path TEXT,sha TEXT,rows_done INTEGER,complete INTEGER,
 PRIMARY KEY(kind,path));
CREATE TABLE IF NOT EXISTS images(
 image_id TEXT PRIMARY KEY,run_id TEXT,camera_id TEXT,captured_at TEXT,repo TEXT,revision TEXT,path TEXT,
 expected_bytes INTEGER,source_checksum TEXT,image_sha TEXT,row_index INTEGER,image_column TEXT,
 c0 INTEGER,c1 INTEGER,c2 INTEGER,c3 INTEGER,status TEXT,error TEXT,max_det INTEGER,count_file_row INTEGER
) WITHOUT ROWID;
"""


def require(value, code):
    if not value:
        raise ValueError(code)


def save_json(path, value):
    path = Path(path)
    temporary = path.with_suffix(path.suffix + '.partial')
    temporary.write_text(json.dumps(value, indent=2, default=str, allow_nan=False) + '\n')
    temporary.replace(path)


@contextmanager
def workspace(work):
    work = Path(work)
    work.mkdir(parents=True, exist_ok=True)
    with (work / '.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield work


def load_inputs(config_path, source):
    config = json.loads(Path(config_path).read_text())
    source = Path(source)
    require(sha256_file(source / 'campaign.json') == config['campaign_sha256'], 'INVENTORY_CAMPAIGN_CHECKSUM')
    campaign = json.loads((source / 'campaign.json').read_text())
    cohort = json.loads(Path(config['cohort_manifest']).read_text())
    require(digest({k: v for k, v in cohort.items() if k != 'cohort_id'}) == cohort['cohort_id'], 'INVENTORY_COHORT_CHECKSUM')
    require(len(cohort['node_ids']) == len(set(cohort['node_ids'])) == 28, 'INVENTORY_REQUIRES_28_CAMERAS')
    require(config['schema_version'] == 1 and re.fullmatch('[a-f0-9]{40}', config['revision']), 'INVENTORY_CONFIG_VERSION')
    require(1 <= config['chunk_rows'] <= 100000, 'INVENTORY_CHUNK_LIMIT')
    require(campaign['final'] and campaign['weights_sha256'] == config['weights_sha256'], 'INVENTORY_CAMPAIGN_NOT_FINAL')
    declared = json.loads(Path(config['historical_sources_manifest']).read_text())['sources']
    runs, parsers = {}, {}
    for run in campaign['runs']:
        name = 'metadata/' + run['run_id'] + '.json'
        info = campaign['files'][name]
        require(sha256_file(source / name) == info['sha256'], 'INVENTORY_RUN_METADATA_CHECKSUM')
        metadata = json.loads((source / name).read_text())
        require(metadata['final'] and metadata['expected_images'] == metadata['committed_images'] == run['expected_images']
                and metadata['run_id'] == run['run_id'] and metadata['spec_hash'] == run['spec_hash'],
                'INVENTORY_RUN_NOT_FINAL_OR_MISMATCH')
        for item in metadata['sources']:
            repo, revision = item['repo_id'], item['revision']
            require(repo in declared and revision == declared[repo]['revision'], 'INVENTORY_SOURCE_REVISION_MISMATCH')
            parsers[(repo, revision)] = item['parser']
        for role in ('source_manifests', 'data'):
            filename = role + '/' + run['run_id'] + '.parquet'
            record = campaign['files'][filename]
            require((source / filename).stat().st_size == record['bytes']
                    and sha256_file(source / filename) == record['sha256'], 'INVENTORY_INPUT_CHECKSUM_MISMATCH')
            require(pq.ParquetFile(source / filename).metadata.num_rows == run['expected_images'], 'INVENTORY_INPUT_ROWCOUNT')
        runs[run['run_id']] = metadata
    require(set(repo for repo, _ in parsers) == set(declared), 'INVENTORY_SOURCE_COVERAGE_MISMATCH')
    require(sum(r['expected_images'] for r in campaign['runs']) == campaign['total_observations'], 'INVENTORY_CAMPAIGN_TOTAL')
    return config, campaign, cohort, runs, parsers


def _batches(path, offset, batch_size=5000):
    position = 0
    for batch in pq.ParquetFile(path).iter_batches(batch_size=batch_size):
        end = position + len(batch)
        if end > offset:
            yield position + max(0, offset - position), batch.slice(max(0, offset - position)).to_pylist()
        position = end


def _progress(db, kind, filename, sha):
    row = db.execute('SELECT sha,rows_done,complete FROM progress WHERE kind=? AND path=?', (kind, filename)).fetchone()
    require(row is None or row[0] == sha, 'INVENTORY_RESUME_INPUT_CHANGED')
    return (row[1], row[2]) if row else (0, 0)


def reconcile(db, config, campaign, cohort, runs, parsers, source):
    nodes = set(cohort['node_ids'])
    for run in campaign['runs']:
        run_id = run['run_id']
        for kind, prefix in [('images', 'source_manifests'), ('counts', 'data')]:
            filename = prefix + '/' + run_id + '.parquet'
            checksum = campaign['files'][filename]['sha256']
            offset, complete = _progress(db, kind, filename, checksum)
            if complete:
                continue
            for position, rows in _batches(source / filename, offset):
                with db:
                    for index, row in enumerate(rows):
                        image_id, camera = row['source_image_id'], row['camera_id']
                        require(camera in nodes, 'INVENTORY_CAMERA_OUTSIDE_COHORT')
                        parser = parsers.get((row['repo_id'], row['revision']))
                        require(parser is not None, 'INVENTORY_UNDECLARED_SOURCE')
                        captured = utc(row['observed_at']).isoformat()
                        if kind == 'images':
                            try:
                                db.execute('INSERT INTO images(image_id,run_id,camera_id,captured_at,repo,revision,path,'
                                           'expected_bytes,source_checksum) VALUES(?,?,?,?,?,?,?,?,?)',
                                           (image_id, run_id, camera, captured, row['repo_id'], row['revision'],
                                            row['source_path'], row['expected_bytes'], row['source_checksum']))
                            except sqlite3.IntegrityError as error:
                                raise ValueError('INVENTORY_DUPLICATE_SOURCE_IMAGE') from error
                        else:
                            old = db.execute('SELECT run_id,camera_id,captured_at,repo,revision,path,source_checksum,status '
                                             'FROM images WHERE image_id=?', (image_id,)).fetchone()
                            require(old is not None, 'INVENTORY_COUNT_WITHOUT_SOURCE_IMAGE')
                            require(old[:6] == (run_id, camera, captured, row['repo_id'], row['revision'], row['source_path']),
                                    'INVENTORY_SOURCE_COUNT_IDENTITY_MISMATCH')
                            require(old[7] is None, 'INVENTORY_DUPLICATE_COUNT')
                            require(image_id == digest([row['repo_id'], row['revision'], row['source_path'], row['row_index']]),
                                    'INVENTORY_IMAGE_ID_MISMATCH')
                            require(row['run_id'] == run_id and row['spec_hash'] == runs[run_id]['spec_hash']
                                    and row['weights_sha256'] == config['weights_sha256']
                                    and row['roi_sha256'] == config['roi_sha256'], 'INVENTORY_DETECTOR_IDENTITY_MISMATCH')
                            counts = [row[k] for k in ('count_2wheel', 'count_bus', 'count_car', 'count_truck')]
                            status, error = row['status'], row['error_code']
                            require((status == 'ok' and error is None and all(type(v) is int and 0 <= v <= 2147483647
                                     for v in counts) and sum(counts) == row['total_vehicles']) or
                                    (status == 'error' and bool(error) and all(v is None for v in counts)
                                     and row['total_vehicles'] is None), 'INVENTORY_INVALID_COUNTS')
                            image_sha = row['image_sha256']
                            require(image_sha is None or re.fullmatch('[a-f0-9]{64}', image_sha), 'INVENTORY_INVALID_IMAGE_SHA256')
                            if image_sha and old[6] and len(old[6]) == 64:
                                require(image_sha == old[6], 'INVENTORY_IMAGE_SOURCE_CHECKSUM_MISMATCH')
                            embedded = row['row_index'] is not None
                            column = parser.get('image_column') if embedded else None
                            require(not embedded or bool(column), 'INVENTORY_EMBEDDED_IMAGE_COLUMN_REQUIRED')
                            if not embedded and parser.get('filename_regex'):
                                match = re.fullmatch(parser['filename_regex'], row['source_path'])
                                require(match is not None and match['camera'] == camera, 'INVENTORY_FILENAME_CAMERA_MISMATCH')
                                from zoneinfo import ZoneInfo
                                expected = datetime.strptime(match['timestamp'], parser['timestamp_format']).replace(
                                    tzinfo=ZoneInfo('Asia/Ho_Chi_Minh')).astimezone(timezone.utc).isoformat()
                                require(expected == captured, 'INVENTORY_FILENAME_TIME_MISMATCH')
                            db.execute('UPDATE images SET image_sha=?,row_index=?,image_column=?,c0=?,c1=?,c2=?,c3=?,'
                                       'status=?,error=?,max_det=?,count_file_row=? WHERE image_id=?',
                                       (image_sha, row['row_index'], column, *counts, status, error,
                                        int(row['max_det_reached']), position + index, image_id))
                    db.execute('INSERT OR REPLACE INTO progress VALUES(?,?,?,?,?)',
                               (kind, filename, checksum, position + len(rows), int(position + len(rows) == run['expected_images'])))
                print(json.dumps({'stage': kind, 'run': run_id, 'rows': position + len(rows)}), flush=True)
    counts = dict(db.execute('SELECT status,count(*) FROM images GROUP BY status').fetchall())
    require(None not in counts and counts.get('ok', 0) == campaign['ok'] and counts.get('error', 0) == campaign['errors'],
            'INVENTORY_MISSING_COUNTS_OR_STATUS_TOTAL_MISMATCH')
    expected_sources = {(s['repo_id'], s['revision']): s['files'] for run in runs.values() for s in run['sources']}
    actual_sources = {(repo, revision): n for repo, revision, n in
                      db.execute('SELECT repo,revision,count(*) FROM images GROUP BY repo,revision')}
    require(actual_sources == expected_sources, 'INVENTORY_PER_SOURCE_TOTAL_MISMATCH')


def export(db, config, campaign, cohort, inventory_id, work):
    with db:
        db.execute('CREATE INDEX IF NOT EXISTS export_order ON images(captured_at,camera_id,image_id)')
    db.row_factory = sqlite3.Row
    output = work / 'parts'
    output.mkdir(exist_ok=True)
    parts, records, last_day = [], [], None

    def flush():
        if not records:
            return
        part_no = len(parts)
        index_path, bronze_path = output / f'{part_no:05d}-index.parquet', output / f'{part_no:05d}-images.parquet'
        index_rows, bronze_rows = [], []
        for row in records:
            image_sha = row['image_sha'] or (row['source_checksum'] if row['source_checksum'] and len(row['source_checksum']) == 64 else None)
            image = ImageEvent(image_id=row['image_id'], camera_id=row['camera_id'], captured_at=row['captured_at'],
                               image_uri=f"hf://datasets/{row['repo']}@{row['revision']}/{row['path']}",
                               image_sha256=image_sha, row_index=row['row_index'], image_column=row['image_column'])
            payload = image.model_dump(mode='json')
            bronze_rows.append({'lane': config.get('lane', 'live'), 'delivery_id': None, **image.model_dump(exclude={'schema_version'}),
                                'payload': canonical(payload)})
            item = {**image.model_dump(exclude={'schema_version'}),
                    'checksum_origin': 'inference_bytes' if row['image_sha'] else 'source_manifest' if image_sha else 'unavailable',
                    'expected_bytes': row['expected_bytes'], 'count_run_id': row['run_id'], 'count_file_row': row['count_file_row'],
                    'counts': [row['c0'], row['c1'], row['c2'], row['c3']] if row['status'] == 'ok' else None,
                    'status': row['status'], 'error': row['error'], 'max_det_reached': bool(row['max_det'])}
            # Canonical JSON uses the same UTC representation as the source contract.
            item['record_sha256'] = digest({**item, 'captured_at': payload['captured_at']})
            index_rows.append(item)
        pq.write_table(pa.Table.from_pylist(bronze_rows, schema=IMAGE_SCHEMA), bronze_path, compression='zstd')
        pq.write_table(pa.Table.from_pylist(index_rows, schema=INDEX_SCHEMA), index_path, compression='zstd')
        parts.append({'number': part_no, 'rows': len(records), 'date': last_day,
                      'time_min': records[0]['captured_at'], 'time_max': records[-1]['captured_at'],
                      'bronze': {'path': str(bronze_path.relative_to(work)), 'sha256': sha256_file(bronze_path),
                                 'bytes': bronze_path.stat().st_size},
                      'index': {'path': str(index_path.relative_to(work)), 'sha256': sha256_file(index_path),
                                'bytes': index_path.stat().st_size}})
        records.clear()

    for row in db.execute('SELECT * FROM images ORDER BY captured_at,camera_id,image_id'):
        day = row['captured_at'][:10]
        if records and (len(records) >= config['chunk_rows'] or last_day != day):
            flush()
        last_day = day
        records.append(row)
    flush()
    cameras = [dict(r) for r in db.execute('SELECT camera_id,count(*) AS images,min(captured_at) AS first_at,'
                                         "max(captured_at) AS last_at,sum(status='error') AS errors "
                                         'FROM images GROUP BY camera_id ORDER BY camera_id')]
    require({r['camera_id'] for r in cameras} == set(cohort['node_ids']), 'INVENTORY_CAMERA_COVERAGE_INCOMPLETE')
    source_counts = [dict(r) for r in db.execute('SELECT repo,revision,count(*) AS images FROM images GROUP BY repo,revision')]
    report = {'images': sum(r['images'] for r in cameras), 'ok': campaign['ok'], 'errors': campaign['errors'],
              'duplicates': 0, 'missing_counts': 0, 'cameras': cameras, 'sources': source_counts,
              'missing_checksum': db.execute('SELECT count(*) FROM images WHERE image_sha IS NULL '
                                            'AND (source_checksum IS NULL OR length(source_checksum)<>64)').fetchone()[0]}
    require(report['images'] == campaign['total_observations'], 'INVENTORY_FINAL_ROWCOUNT_MISMATCH')
    manifest = {'schema_version': 1, 'inventory_id': inventory_id, 'config': config, 'cohort_id': cohort['cohort_id'],
                'scope': 'complete frozen campaign inventory; not current mutable source heads',
                'report': report, 'parts': parts,
                'count_sources': {r['run_id']: {'uri': f"hf://datasets/{config['repo_id']}@{config['revision']}/data/{r['run_id']}.parquet",
                                 **campaign['files']['data/' + r['run_id'] + '.parquet']} for r in campaign['runs']}}
    manifest['manifest_sha256'] = digest(manifest)
    save_json(work / 'manifest.json', manifest)
    return manifest


def build(config_path, source_dir, workdir):
    with workspace(workdir) as work:
        config, campaign, cohort, runs, parsers = load_inputs(config_path, source_dir)
        inventory_id = digest([config, cohort['cohort_id']])
        db = sqlite3.connect(work / 'inventory.sqlite')
        try:
            db.executescript('PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA cache_size=-65536;' + SQLITE_SCHEMA)
            old = db.execute('SELECT value FROM identity').fetchone()
            require(old is None or old[0] == inventory_id, 'INVENTORY_WORKSPACE_CONFIG_CHANGED')
            with db:
                db.execute('INSERT OR IGNORE INTO identity VALUES(?)', (inventory_id,))
            reconcile(db, config, campaign, cohort, runs, parsers, Path(source_dir))
            return export(db, config, campaign, cohort, inventory_id, work)
        except Exception as error:
            save_json(work / 'failure.json', {'status': 'FAILED', 'error_type': type(error).__name__,
                                            'code': str(error) if isinstance(error, ValueError) else None})
            raise
        finally:
            db.close()


def main():
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='action', required=True)
    p = sub.add_parser('build')
    p.add_argument('--config', default='config/image-inventory-28.json')
    p.add_argument('--source-dir', default='data/inventory-28/source')
    p.add_argument('--workdir', default='data/inventory-28/build')
    p = sub.add_parser('publish')
    p.add_argument('--workdir', default='data/inventory-28/build')
    p.add_argument('--limit-parts', type=int)
    p = sub.add_parser('reference-publish')
    p.add_argument('--workdir', default='data/inventory-28/build')
    p.add_argument('--source-dir')
    p.add_argument('--limit-parts', type=int)
    p = sub.add_parser('query')
    p.add_argument('--inventory-id', required=True)
    p.add_argument('--camera', required=True)
    p.add_argument('--start', required=True)
    p.add_argument('--stop', required=True)
    p.add_argument('--limit', type=int, default=100)
    p = sub.add_parser('restore-index')
    p.add_argument('--manifest-key', required=True)
    p.add_argument('--manifest-sha256', required=True)
    args = parser.parse_args()
    if args.action == 'build':
        manifest = build(args.config, args.source_dir, args.workdir)
        print(json.dumps({'inventory_id': manifest['inventory_id'], 'report': manifest['report'],
                          'parts': len(manifest['parts'])}), flush=True)
    else:
        from .image_index import ImageIndex
        from .settings import Settings
        from .store import Store
        settings = Settings.env()
        index = ImageIndex(Store(settings.database_url), settings)
        if args.action == 'publish':
            result = index.publish(args.workdir, args.limit_parts)
        elif args.action == 'reference-publish':
            result = index.publish_reference(args.workdir, args.source_dir, args.limit_parts)
        elif args.action == 'restore-index':
            result = index.restore(args.manifest_key, args.manifest_sha256)
        else:
            result = index.query(args.inventory_id, args.camera, args.start, args.stop, args.limit)
        print(json.dumps(result, default=str), flush=True)


if __name__ == '__main__':
    main()
