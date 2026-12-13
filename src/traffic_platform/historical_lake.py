"""Bounded cold import of reconciled image counts, with independent minute verification."""

import json
import shutil
import sqlite3
import tempfile
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq
from psycopg.types.json import Jsonb

from . import lake_catalog as catalog
from .contracts import CountEvent, canonical, digest, minute_end, utc
from .image_index import ImageIndex, validate_record, verify_manifest as verify_inventory
from .image_inventory import require, save_json, workspace
from .lake import atomic_parquet
from .lake_service import Lake, SCHEMAS_BY_DATASET
from .sources import sha256_file

SCHEMA = """
CREATE TABLE IF NOT EXISTS lake_history_runs (
 history_id text NOT NULL,bucket_uri text NOT NULL,lane text NOT NULL,
 manifest jsonb NOT NULL,state text NOT NULL CHECK(state IN ('PENDING','COMMITTED')),
 recovery_key text,recovery_sha256 text,completed_at timestamptz,
 PRIMARY KEY(history_id,bucket_uri,lane)
);
CREATE TABLE IF NOT EXISTS lake_history_parts (
 history_id text NOT NULL,bucket_uri text NOT NULL,lane text NOT NULL,number integer NOT NULL,
 dataset text NOT NULL,rows bigint NOT NULL,sha256 text NOT NULL,
 commit_id text NOT NULL REFERENCES lake_commits(commit_id),object_id text NOT NULL REFERENCES lake_objects(object_id),
 PRIMARY KEY(history_id,bucket_uri,lane,number),
 FOREIGN KEY(history_id,bucket_uri,lane) REFERENCES lake_history_runs(history_id,bucket_uri,lane)
);
"""


def count_row(row, config, lane):
    event = CountEvent(event_id=digest([row['image_id'], config['detector_id']]), image_id=row['image_id'],
                       camera_id=row['camera_id'], captured_at=row['captured_at'], detector_id=config['detector_id'],
                       status=row['status'], counts=row['counts'], error=row['error'],
                       max_det_reached=row['max_det_reached'])
    return {'lane': lane, **event.model_dump(exclude={'schema_version', 'max_det_reached'}),
            'counts': list(event.counts) if event.counts is not None else None,
            'minute_end': minute_end(event.captured_at), 'payload': canonical(event.model_dump(mode='json')),
            'archived': False, 'created_at': event.captured_at}


def minute_row(camera, end, revision, good, bad, counts, span, config, lane, gold=False):
    row = {'lane': lane, 'camera_id': camera, 'detector_id': config['detector_id'], 'minute_end': int(end),
           'revision': int(revision), 'counts': list(counts) if good else None, 'valid_images': int(good),
           'error_images': int(bad), 'span_seconds': float(span or 0),
           'eligible': bool(good >= 2 and (span or 0) >= 10 and bad == 0),
           'updated_at': datetime.fromtimestamp(end, timezone.utc)}
    row.update({'missing': not bool(good)} if gold else {'archived': False})
    return row


def check_manifest(m):
    require(m['schema_version'] == 1 and m['lane'] == 'backfill', 'HISTORY_MANIFEST_VERSION_OR_LANE')
    require(digest({k: v for k, v in m.items() if k != 'manifest_sha256'}) == m['manifest_sha256'], 'HISTORY_MANIFEST_HASH')
    require(m['history_id'] == digest([m['inventory_id'], m['lane'], m['transform']]), 'HISTORY_ID_MISMATCH')
    require([p['number'] for p in m['parts']] == list(range(len(m['parts']))), 'HISTORY_PART_SEQUENCE')
    for name in ('image_manifests', 'counts', 'minute_features', 'minute_series_v1'):
        expected = m['images'] if name in ('image_manifests', 'counts') else m['minutes']
        require(sum(p['rows'] for p in m['parts'] if p['dataset'] == name) == expected, 'HISTORY_PART_TOTALS')


def build(inventory_dir, workdir):
    inventory_dir = Path(inventory_dir)
    source = json.loads((inventory_dir / 'manifest.json').read_text())
    verify_inventory(source)
    with workspace(workdir) as work:
        transform = {'version': 1, 'aggregation': 'mean_valid_image_counts', 'window_seconds': 60,
                     'eligibility': 'valid>=2 and valid_span>=10 and errors=0',
                     'timestamps': 'created_at=captured_at; updated_at=minute_end; original processing time in pinned source',
                     'gaps': 'observed buckets only; no gap filling; no historical 13-second resampling'}
        identity = digest([source['inventory_id'], 'backfill', transform])
        if (work / 'manifest.json').exists():
            old = json.loads((work / 'manifest.json').read_text())
            check_manifest(old)
            require(old['history_id'] == identity and old['inventory_manifest_sha256'] == source['manifest_sha256'],
                    'HISTORY_BUILD_INPUT_CHANGED')
        (work / 'parts').mkdir(exist_ok=True)
        parts, provenance, images = [], {}, 0

        def add(dataset, rows=None, original=None, times=None, extra=None):
            number = len(parts)
            path = work / 'parts' / f'{number:05d}-{dataset}.parquet'
            if original:
                shutil.copyfile(original, path)
                n = pq.ParquetFile(path).metadata.num_rows
            else:
                atomic_parquet(path, rows, SCHEMAS_BY_DATASET[dataset])
                n = len(rows)
            part = {'number': number, 'dataset': dataset, 'path': str(path.relative_to(work)), 'rows': n,
                    'sha256': sha256_file(path), 'bytes': path.stat().st_size,
                    'time_min': min(times), 'time_max': max(times), **(extra or {})}
            parts.append(part)

        for part in source['parts']:
            raw, index = inventory_dir / part['bronze']['path'], inventory_dir / part['index']['path']
            require(sha256_file(raw) == part['bronze']['sha256'] and sha256_file(index) == part['index']['sha256'],
                    'HISTORY_INVENTORY_PART_HASH')
            proof = work / 'parts' / f'provenance-{part["number"]:05d}.parquet'
            shutil.copyfile(index, proof)
            ref = {'path': str(proof.relative_to(work)), 'sha256': sha256_file(proof), 'bytes': proof.stat().st_size}
            provenance[str(part['number'])] = ref
            times = [utc(part['time_min']).timestamp(), utc(part['time_max']).timestamp()]
            add('image_manifests', original=raw, times=times, extra={'provenance': str(part['number'])})
            rows = []
            for batch in pq.ParquetFile(index).iter_batches(batch_size=5000):
                for row in batch.to_pylist():
                    validate_record(row)
                    rows.append(count_row(row, source['config'], 'backfill'))
            # Bronze input belongs to the inventory's original lane; this cold import has its own namespace.
            bronze_rows = pq.ParquetFile(raw).read().to_pylist()
            for row in bronze_rows:
                row['lane'] = 'backfill'
            atomic_parquet(work / parts[-1]['path'], bronze_rows, SCHEMAS_BY_DATASET['image_manifests'])
            parts[-1].update(sha256=sha256_file(work / parts[-1]['path']), bytes=(work / parts[-1]['path']).stat().st_size)
            add('counts', rows=rows, times=times, extra={'provenance': str(part['number'])})
            images += len(rows)
            print(json.dumps({'stage': 'history_counts_build', 'inventory_part': part['number'], 'images': images}), flush=True)
        require(images == source['report']['images'], 'HISTORY_IMAGE_TOTAL')
        # The reconciled SQLite spool is immutable input; aggregate across all shard/run boundaries.
        db = sqlite3.connect((inventory_dir / 'inventory.sqlite').resolve().as_uri() + '?mode=ro', uri=True)
        db.execute('PRAGMA cache_size=-65536')
        db.execute('PRAGMA temp_store=FILE')
        db.create_function('epoch', 1, lambda value: utc(value).timestamp(), deterministic=True)
        sql = """SELECT camera_id,(CAST(strftime('%s',captured_at) AS INTEGER)/60+1)*60 AS tick,
          count(*),sum(status='ok'),sum(status='error'),avg(c0),avg(c1),avg(c2),avg(c3),
          max(CASE WHEN status='ok' THEN epoch(captured_at) END)
           -min(CASE WHEN status='ok' THEN epoch(captured_at) END)
          FROM images GROUP BY tick,camera_id ORDER BY tick,camera_id"""
        minutes, observations, day, buffer = 0, 0, None, []

        def flush():
            if not buffer:
                return
            ticks = [r['minute_end'] for r in buffer]
            add('minute_features', rows=buffer, times=ticks)
            gold = [{k: v for k, v in r.items() if k != 'archived'} | {'missing': r['counts'] is None} for r in buffer]
            add('minute_series_v1', rows=gold, times=ticks)

        for camera, end, revision, good, bad, *values in db.execute(sql):
            next_day = end // 86400
            if day is not None and (next_day != day or len(buffer) >= 50000):
                flush()
                buffer = []
            day = next_day
            buffer.append(minute_row(camera, end, revision, good, bad, values[:4], values[4], source['config'], 'backfill'))
            minutes += 1
            observations += revision
        flush()
        db.close()
        require(observations == images, 'HISTORY_MINUTE_CARDINALITY')
        manifest = {'schema_version': 1, 'history_id': identity, 'inventory_id': source['inventory_id'], 'lane': 'backfill',
                    'transform': transform, 'config': source['config'], 'inventory_manifest_sha256': source['manifest_sha256'],
                    'count_sources': source['count_sources'], 'images': images, 'errors': source['report']['errors'],
                    'cameras': source['report']['cameras'], 'minutes': minutes, 'parts': parts, 'provenance': provenance}
        manifest['manifest_sha256'] = digest(manifest)
        check_manifest(manifest)
        save_json(work / 'manifest.json', manifest)
        return manifest


class History:
    def __init__(self, store, settings, backend=None):
        require(settings.lane == 'backfill', 'HISTORY_REQUIRES_BACKFILL_LANE')
        self.store, self.settings = store, settings
        self.lake = Lake(store, settings, backend)
        self.backend = self.lake.backend

    def migrate(self):
        ImageIndex(self.store, self.settings, self.backend).migrate()
        with self.store.connect() as conn:
            conn.execute(SCHEMA)

    def lock(self, conn):
        conn.execute('SELECT pg_advisory_lock(hashtext(%s))', ('lake:' + self.backend.uri + ':backfill',))

    def key(self, identity):
        return identity, self.backend.uri, 'backfill'

    def job(self, conn, manifest):
        check_manifest(manifest)
        key = self.key(manifest['history_id'])
        other = conn.execute('SELECT 1 FROM lake_history_runs WHERE bucket_uri=%s AND lane=%s AND history_id<>%s',
                             (self.backend.uri, 'backfill', key[0])).fetchone()
        require(not other, 'HISTORY_NAMESPACE_ALREADY_BOUND')
        conn.execute("INSERT INTO lake_history_runs(history_id,bucket_uri,lane,manifest,state) VALUES(%s,%s,%s,%s,'PENDING') "
                     'ON CONFLICT DO NOTHING', (*key, Jsonb(manifest)))
        row = conn.execute('SELECT * FROM lake_history_runs WHERE history_id=%s AND bucket_uri=%s AND lane=%s', key).fetchone()
        require(row['manifest'] == manifest, 'HISTORY_IMMUTABLE_MANIFEST_CONFLICT')
        return row

    def publish(self, workdir, limit_parts=None):
        require(limit_parts is None or limit_parts > 0, 'HISTORY_INVALID_LIMIT')
        with workspace(workdir) as work:
            manifest = json.loads((work / 'manifest.json').read_text())
            self.migrate()
            with self.store.connect() as conn:
                self.lock(conn)
                self.job(conn, manifest)
                conn.commit()
                pending = conn.execute("SELECT manifest,receipts FROM lake_commits WHERE bucket_uri=%s AND lane='backfill' "
                                       "AND state='PENDING'", (self.backend.uri,)).fetchall()
                by_sha = {p['sha256']: p for p in manifest['parts']}
                for item in pending:
                    require(not item['receipts'], 'HISTORY_FOREIGN_PENDING_COMMIT')
                    for obj in item['manifest']['add']:
                        require(obj['sha256'] in by_sha and obj['metadata'].get('history_id') == manifest['history_id'],
                                'HISTORY_FOREIGN_PENDING_COMMIT')
                        part = by_sha[obj['sha256']]
                        path = work / part['path']
                        require(sha256_file(path) == part['sha256'], 'HISTORY_STAGING_HASH')
                        shutil.copyfile(path, self.lake.stage / (obj['sha256'] + '.parquet'))
                    self.lake._finish(conn, item['manifest'], [])
                done, verified_proofs = 0, set()
                for dataset in ('image_manifests', 'counts', 'minute_features', 'minute_series_v1'):
                    waiting = []
                    for part in manifest['parts']:
                        if part['dataset'] != dataset:
                            continue
                        old = conn.execute('SELECT * FROM lake_history_parts WHERE history_id=%s AND bucket_uri=%s '
                                           'AND lane=%s AND number=%s', (*self.key(manifest['history_id']), part['number'])).fetchone()
                        if old:
                            require(old['sha256'] == part['sha256'] and old['rows'] == part['rows'], 'HISTORY_RECEIPT_CONFLICT')
                        else:
                            waiting.append(part)
                    while waiting:
                        if limit_parts is not None and done >= limit_parts:
                            return {'state': 'PENDING', 'history_id': manifest['history_id']}
                        count = min(8, len(waiting), limit_parts-done if limit_parts is not None else 8)
                        batch, waiting = waiting[:count], waiting[count:]
                        objects = []
                        for part in batch:
                            metadata = {'history_id': manifest['history_id'], 'inventory_id': manifest['inventory_id'],
                                        'weights_sha256': manifest['config']['weights_sha256'], 'roi_sha256': manifest['config']['roi_sha256'],
                                        'count_sources': manifest['count_sources']}
                            if 'provenance' in part:
                                proof = manifest['provenance'][part['provenance']]
                                proof_key = f"history/{manifest['history_id']}/provenance/{proof['sha256']}.parquet"
                                if proof_key not in verified_proofs:
                                    self.backend.put_verified(proof_key, work / proof['path'], proof['sha256'])
                                    verified_proofs.add(proof_key)
                                metadata['provenance'] = {'key': proof_key, **{k: v for k, v in proof.items() if k != 'path'}}
                            path = work / part['path']
                            require(sha256_file(path) == part['sha256'], 'HISTORY_PART_HASH')
                            objects.append(self.lake._object(dataset, path, part['rows'], [part['time_min'], part['time_max']], metadata))
                        commit = self.lake._publish(conn, dataset, [], objects)
                        for part, obj in zip(batch, objects, strict=True):
                            conn.execute('INSERT INTO lake_history_parts VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s)',
                                         (*self.key(manifest['history_id']), part['number'], part['dataset'], part['rows'],
                                          part['sha256'], commit, obj['object_id']))
                        conn.commit()
                        for part, obj in zip(batch, objects, strict=True):
                            self.lake._local(obj).unlink(missing_ok=True)
                            done += 1
                            print(json.dumps({'stage': 'history_publish', 'part': part['number'], 'dataset': dataset, 'rows': part['rows']}), flush=True)
                root = self.root(conn, manifest)
                checksum = digest(root)
                key = f"history/{manifest['history_id']}/{checksum}.json"
                path = work / 'recovery.json'
                path.write_text(canonical(root))
                self.backend.put_verified(key, path, checksum)
                conn.execute("UPDATE lake_history_runs SET state='COMMITTED',recovery_key=%s,recovery_sha256=%s,"
                             'completed_at=coalesce(completed_at,now()) WHERE history_id=%s AND bucket_uri=%s AND lane=%s',
                             (key, checksum, *self.key(manifest['history_id'])))
                conn.execute('INSERT INTO lake_sources(source_id,uri,kind,metadata) VALUES(%s,%s,%s,%s) ON CONFLICT DO NOTHING',
                             ('history-' + manifest['history_id'], self.backend.uri + '/' + key, 'manifest',
                              Jsonb({'history_id': manifest['history_id'], 'images': manifest['images'], 'minutes': manifest['minutes'],
                                     'recovery_key': key, 'recovery_sha256': checksum, 'lane': 'backfill'})))
                conn.commit()
                result = {'state': 'COMMITTED', 'history_id': manifest['history_id'], 'images': manifest['images'],
                          'minutes': manifest['minutes'], 'recovery_key': key, 'recovery_sha256': checksum, 'heads': root['heads']}
                save_json(work / 'publication.json', result)
                return result

    def root(self, conn, manifest):
        parts = conn.execute('SELECT number,dataset,rows,sha256,commit_id,object_id FROM lake_history_parts '
                             'WHERE history_id=%s AND bucket_uri=%s AND lane=%s ORDER BY number', self.key(manifest['history_id'])).fetchall()
        require(len(parts) == len(manifest['parts']), 'HISTORY_INCOMPLETE_PARTS')
        heads = {}
        for dataset in {p['dataset'] for p in parts}:
            head = catalog.latest(conn, self.backend.uri, dataset, 'backfill')
            expected = {p['object_id'] for p in parts if p['dataset'] == dataset}
            require(head and {p['object_id'] for p in catalog.files(conn, head['commit_id'])} == expected, 'HISTORY_SNAPSHOT_MEMBERSHIP')
            heads[dataset] = head['commit_id']
        return {'schema_version': 1, 'bucket_uri': self.backend.uri, 'lane': 'backfill', 'manifest': manifest, 'parts': parts, 'heads': heads}

    def restore(self, key, checksum):
        self.migrate()
        with tempfile.TemporaryDirectory(dir=self.lake.root) as directory:
            path = self.backend.verified_download(key, Path(directory) / 'root.json', checksum)
            root = json.loads(path.read_text())
        require(root['bucket_uri'] == self.backend.uri and root['lane'] == 'backfill' and root['schema_version'] == 1, 'HISTORY_RESTORE_SCOPE')
        manifest = root['manifest']
        check_manifest(manifest)
        for dataset, head in root['heads'].items():
            self.lake.restore(dataset, head)
        with self.store.connect() as conn:
            self.lock(conn)
            self.job(conn, manifest)
            for expected, part in zip(manifest['parts'], root['parts'], strict=True):
                require(part['number'] == expected['number'] and part['sha256'] == expected['sha256']
                        and part['dataset'] == expected['dataset'] and part['rows'] == expected['rows'], 'HISTORY_RESTORE_RECEIPT')
                require(part['object_id'] in {o['object_id'] for o in catalog.files(conn, part['commit_id'])}, 'HISTORY_RESTORE_OBJECT')
                conn.execute('INSERT INTO lake_history_parts VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING',
                             (*self.key(manifest['history_id']), part['number'], part['dataset'], part['rows'],
                              part['sha256'], part['commit_id'], part['object_id']))
            require(self.root(conn, manifest) == root, 'HISTORY_RESTORE_ROOT_MISMATCH')
            conn.execute("UPDATE lake_history_runs SET state='COMMITTED',recovery_key=%s,recovery_sha256=%s,completed_at=now() "
                         'WHERE history_id=%s AND bucket_uri=%s AND lane=%s', (key, checksum, *self.key(manifest['history_id'])))
            conn.commit()
        return {'restored': True, 'history_id': manifest['history_id'], 'images': manifest['images'], 'minutes': manifest['minutes']}

    def verify(self, identity, output=None):
        """Always download remote bytes; rebuild an independent SUM/count oracle from Silver."""
        with self.store.connect() as conn:
            job = conn.execute("SELECT * FROM lake_history_runs WHERE history_id=%s AND bucket_uri=%s AND lane=%s AND state='COMMITTED'",
                               self.key(identity)).fetchone()
            require(job is not None, 'HISTORY_NOT_COMMITTED')
            root = self.root(conn, job['manifest'])
        manifest = root['manifest']
        with tempfile.TemporaryDirectory(dir=self.lake.root) as directory:
            folder = Path(directory)
            remote_root = self.backend.verified_download(job['recovery_key'], folder / 'root.json', job['recovery_sha256'])
            require(json.loads(remote_root.read_text()) == root, 'HISTORY_REMOTE_ROOT_MISMATCH')
            oracle = sqlite3.connect(folder / 'oracle.sqlite')
            oracle.executescript('PRAGMA cache_size=-32768; CREATE TABLE minutes(camera TEXT,tick INTEGER,n INTEGER,good INTEGER,bad INTEGER,'
                                'a REAL,b REAL,c REAL,d REAL,lo REAL,hi REAL,PRIMARY KEY(camera,tick)) WITHOUT ROWID;'
                                'CREATE TABLE events(id TEXT PRIMARY KEY) WITHOUT ROWID;'
                                'CREATE TABLE seen(dataset TEXT,camera TEXT,tick INTEGER,PRIMARY KEY(dataset,camera,tick)) WITHOUT ROWID;')
            errors, count_total, minute_totals, cameras = 0, 0, {}, set()
            with self.store.connect() as conn:
                objects = {o['object_id']: o for head in root['heads'].values() for o in catalog.files(conn, head)}
            for part, receipt in zip(manifest['parts'], root['parts'], strict=True):
                obj = objects[receipt['object_id']]
                path = self.backend.verified_download(obj['object_key'], folder / 'part.parquet', part['sha256'])
                file = pq.ParquetFile(path)
                require(file.schema_arrow.equals(SCHEMAS_BY_DATASET[part['dataset']]) and file.metadata.num_rows == part['rows'], 'HISTORY_REMOTE_SCHEMA')
                if part['dataset'] == 'counts':
                    ref = obj['metadata']['provenance']
                    expected_proof = manifest['provenance'][part['provenance']]
                    require(ref['sha256'] == expected_proof['sha256'] and ref['bytes'] == expected_proof['bytes'],
                            'HISTORY_PROVENANCE_BINDING')
                    proof = self.backend.verified_download(ref['key'], folder / 'proof.parquet', ref['sha256'])
                    source_rows = (r for b in pq.ParquetFile(proof).iter_batches(batch_size=5000) for r in b.to_pylist())
                    for batch in file.iter_batches(batch_size=5000):
                        for row in batch.to_pylist():
                            source = next(source_rows)
                            validate_record(source)
                            require(row == count_row(source, manifest['config'], 'backfill'), 'HISTORY_COUNT_PROVENANCE_MISMATCH')
                            require(source['count_run_id'] in manifest['count_sources'], 'HISTORY_UNKNOWN_COUNT_RUN')
                            oracle.execute('INSERT INTO events VALUES(?)', (row['event_id'],))
                            good = int(row['status'] == 'ok')
                            values = row['counts'] or [0., 0., 0., 0.]
                            at = row['captured_at'].timestamp() if good else None
                            oracle.execute('INSERT INTO minutes VALUES(?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(camera,tick) DO UPDATE SET '
                                           'n=n+1,good=good+excluded.good,bad=bad+excluded.bad,a=a+excluded.a,b=b+excluded.b,'
                                           'c=c+excluded.c,d=d+excluded.d,lo=CASE WHEN excluded.lo IS NULL THEN lo WHEN lo IS NULL THEN excluded.lo '
                                           'ELSE min(lo,excluded.lo) END,hi=CASE WHEN excluded.hi IS NULL THEN hi WHEN hi IS NULL THEN excluded.hi '
                                           'ELSE max(hi,excluded.hi) END',
                                           (row['camera_id'], row['minute_end'], 1, good, 1-good, *values, at, at))
                            count_total += 1
                            errors += 1-good
                            cameras.add(row['camera_id'])
                    require(next(source_rows, None) is None, 'HISTORY_PROVENANCE_ROWCOUNT')
                elif part['dataset'] in ('minute_features', 'minute_series_v1'):
                    for batch in file.iter_batches(batch_size=5000):
                        for row in batch.to_pylist():
                            value = oracle.execute('SELECT n,good,bad,a,b,c,d,lo,hi FROM minutes WHERE camera=? AND tick=?',
                                                   (row['camera_id'], row['minute_end'])).fetchone()
                            require(value is not None, 'HISTORY_MINUTE_WITHOUT_COUNTS')
                            n, good, bad, *rest = value
                            counts = [v/good for v in rest[:4]] if good else [None]*4
                            span = rest[5]-rest[4] if good else 0
                            expected = minute_row(row['camera_id'], row['minute_end'], n, good, bad, counts, span,
                                                  manifest['config'], 'backfill', part['dataset'] == 'minute_series_v1')
                            require(row == expected, 'HISTORY_MINUTE_ORACLE_MISMATCH')
                            oracle.execute('INSERT INTO seen VALUES(?,?,?)', (part['dataset'], row['camera_id'], row['minute_end']))
                            minute_totals[part['dataset']] = minute_totals.get(part['dataset'], 0)+1
                oracle.commit()
                print(json.dumps({'stage': 'history_readback', 'part': part['number'], 'dataset': part['dataset']}), flush=True)
            expected_cameras = {c['camera_id'] for c in manifest['cameras']}
            require(count_total == manifest['images'] and errors == manifest['errors'] and cameras == expected_cameras, 'HISTORY_READBACK_COUNTS_TOTALS')
            require(oracle.execute('SELECT count(*) FROM minutes').fetchone()[0] == manifest['minutes']
                    and minute_totals == {'minute_features': manifest['minutes'], 'minute_series_v1': manifest['minutes']}, 'HISTORY_READBACK_MINUTE_TOTALS')
            oracle.close()
        result = {'passed': True, 'history_id': identity, 'images': count_total, 'errors': errors, 'cameras': len(cameras),
                  'minutes': manifest['minutes'], 'remote_objects': len(objects), 'heads': root['heads'],
                  'provenance_checked_every_count': True, 'gold_verified_from_downloaded_silver': True}
        if output:
            save_json(output, result)
        return result


def main():
    import argparse
    from .settings import Settings
    from .store import Store
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='action', required=True)
    p = sub.add_parser('build')
    p.add_argument('--inventory-dir', default='data/inventory-28/build')
    p.add_argument('--workdir', default='data/history-28/build')
    p = sub.add_parser('publish')
    p.add_argument('--workdir', default='data/history-28/build')
    p.add_argument('--limit-parts', type=int)
    p = sub.add_parser('verify')
    p.add_argument('--history-id', required=True)
    p.add_argument('--output', required=True)
    p = sub.add_parser('restore')
    p.add_argument('--manifest-key', required=True)
    p.add_argument('--manifest-sha256', required=True)
    args = parser.parse_args()
    if args.action == 'build':
        result = build(args.inventory_dir, args.workdir)
        result = {k: result[k] for k in ('history_id', 'images', 'minutes', 'manifest_sha256')}
    else:
        settings = replace(Settings.env(), lane='backfill')
        history = History(Store(settings.database_url), settings)
        if args.action == 'publish':
            result = history.publish(args.workdir, args.limit_parts)
        elif args.action == 'verify':
            result = history.verify(args.history_id, args.output)
        else:
            result = history.restore(args.manifest_key, args.manifest_sha256)
    print(json.dumps(result), flush=True)


if __name__ == '__main__':
    main()
