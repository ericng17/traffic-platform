"""Camera-independent lake snapshots with explicit remote receipts and recoverable publication."""

import json
import shutil
import tempfile
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from . import lake_catalog as catalog
from . import lake_receipts as receipts
from .contracts import CLASSES, ImageEvent, canonical, digest, from_legacy
from .lake import SCHEMAS, atomic_parquet
from .lake_storage import ObjectStore, safe_key
from .sources import SourceCache, manifest_rows, sha256_file

IMAGE_SCHEMA = pa.schema([
    ('lane', pa.string()), ('delivery_id', pa.string()), ('image_id', pa.string()),
    ('camera_id', pa.string()), ('captured_at', pa.timestamp('us', tz='UTC')),
    ('image_uri', pa.string()), ('image_sha256', pa.string()), ('row_index', pa.int64()),
    ('image_column', pa.string()), ('payload', pa.string()),
])
MINUTE_SERIES_SCHEMA = pa.schema([
    field for field in SCHEMAS['minute_features'] if field.name != 'archived'
] + [pa.field('missing', pa.bool_())])
MINUTE_REVISION_FIELDS = ('counts', 'valid_images', 'error_images', 'span_seconds', 'eligible')
DEFINITIONS = {
    name: {'layer': layer, 'schema_version': 1, 'format': 'parquet',
           'keys': catalog.KEYS[name], 'schema': schema.to_string()}
    for name, layer, schema in [
        ('counts', 'silver', SCHEMAS['count_events']),
        ('minute_features', 'silver', SCHEMAS['minute_features']),
        ('minute_series_v1', 'gold', MINUTE_SERIES_SCHEMA),
        ('forecasts', 'gold', SCHEMAS['forecasts']),
        ('image_manifests', 'bronze', IMAGE_SCHEMA),
    ]
}
DEFINITIONS['minute_series_v1']['aggregation'] = {
    'window_seconds': 60, 'window': '[minute_end-60,minute_end)',
    'method': 'mean_valid_image_counts', 'class_order': CLASSES, 'values': 'observed_no_gap_filling',
}
DEFINITIONS['forecast_inputs'] = {'layer': 'gold', 'schema_version': 1, 'format': 'npz',
                                 'keys': ['sha256'], 'tensor': 'inputs[B,C,history,N]'}
TABLES = {'counts': 'count_events', 'minute_features': 'minute_features',
          'minute_series_v1': 'minute_features', 'forecasts': 'forecasts'}
SCHEMAS_BY_DATASET = {'counts': SCHEMAS['count_events'], 'minute_features': SCHEMAS['minute_features'],
                      'minute_series_v1': MINUTE_SERIES_SCHEMA,
                      'forecasts': SCHEMAS['forecasts'], 'image_manifests': IMAGE_SCHEMA}


def manifest_key(dataset, lane, commit_id):
    return f'manifests/{dataset}/{lane}/{commit_id}.json'


class Lake:
    def __init__(self, store, settings, backend=None):
        self.store, self.settings = store, settings
        self.backend = backend or ObjectStore(settings.lake_bucket_uri)
        self.root = Path(settings.lake_dir) / '_managed'
        self.stage = self.root / 'staging'
        self.stage.mkdir(parents=True, exist_ok=True)

    def _local(self, obj):
        path = self.stage / (obj['sha256'] + '.' + obj['metadata']['format'])
        if not path.exists() or sha256_file(path) != obj['sha256']:
            self.backend.verified_download(obj.get('key', obj.get('object_key')), path, obj['sha256'])
        return path

    def _object(self, dataset, path, rows, timestamps, metadata=None):
        checksum = sha256_file(path)
        extension = path.suffix.lstrip('.')
        date = datetime.fromtimestamp(min(timestamps), timezone.utc).strftime('%Y-%m-%d')
        key = (f"{DEFINITIONS[dataset]['layer']}/{dataset}/lane={self.settings.lane}/"
               f'date={date}/{checksum}.{extension}')
        local = self.stage / (checksum + '.' + extension)
        if path != local:
            shutil.copyfile(path, local)
        return {'object_id': digest([self.backend.uri, key]), 'key': key, 'sha256': checksum,
                'bytes': local.stat().st_size, 'rows': rows,
                'metadata': {'format': extension, 'time_min': min(timestamps), 'time_max': max(timestamps),
                             **(metadata or {})}}

    def _parquet(self, dataset, records):
        grouped = defaultdict(list)
        for row in records:
            value = row.get('captured_at', row.get('minute_end', row.get('origin')))
            if isinstance(value, str):
                value = datetime.fromisoformat(value.replace('Z', '+00:00'))
            epoch = int(value.timestamp()) if isinstance(value, datetime) else int(value)
            grouped[epoch // 86400].append((epoch, row))
        result = []
        for items in grouped.values():
            rows = []
            for epoch, row in items:
                exported = {k: canonical(v) if isinstance(v, dict) else v for k, v in row.items()}
                for field in ('captured_at', 'created_at', 'updated_at', 'issued_at'):
                    if isinstance(exported.get(field), str):
                        exported[field] = datetime.fromisoformat(exported[field].replace('Z', '+00:00'))
                exported['archived'] = False
                if dataset == 'minute_series_v1':
                    exported['missing'] = row['counts'] is None
                rows.append(exported)
            with tempfile.TemporaryDirectory(dir=self.root) as directory:
                path = Path(directory) / 'data.parquet'
                atomic_parquet(path, rows, SCHEMAS_BY_DATASET[dataset])
                result.append(self._object(dataset, path, len(rows), [i[0] for i in items]))
        return result

    def _select(self, conn, dataset):
        lane, limit = self.settings.lane, self.settings.lake_batch_rows
        if dataset in TABLES:
            extra = ' AND ' + receipts.exists_sql('forecast_inputs') if dataset == 'forecasts' else ''
            limit = min(limit, 32) if dataset == 'forecasts' else limit
            params = [lane, self.backend.uri]
            if dataset == 'forecasts':
                params.append(self.backend.uri)
            rows = conn.execute(f"SELECT s.* FROM {TABLES[dataset]} s WHERE lane=%s AND NOT "
                                + receipts.exists_sql(dataset) +
                                f"{extra} ORDER BY " + ('origin' if dataset == 'forecasts' else
                                'minute_end' if dataset in receipts.MINUTE_DATASETS else 'created_at') + " LIMIT %s",
                                (*params, limit)).fetchall()
            for row in rows:
                if dataset == 'forecasts':
                    ref = receipts.get(conn, self.backend.uri, 'forecast_inputs', lane, row)
                    row['result'] = {**row['result'], 'lake_input_object_id': ref['object_id'],
                                     'lake_bucket_uri': self.backend.uri}
            return rows, self._parquet(dataset, rows)
        if dataset == 'image_manifests':
            rows = conn.execute("SELECT event_id,payload FROM outbox s WHERE lane=%s AND NOT "
                                + receipts.exists_sql(dataset) +
                                " AND topic LIKE %s ORDER BY created_at LIMIT %s",
                                (lane, self.backend.uri, '%.images.v1', limit)).fetchall()
            records = []
            for row in rows:
                image = ImageEvent.model_validate(row['payload'])
                records.append({'lane': lane, 'delivery_id': row['event_id'], **image.model_dump(
                    exclude={'schema_version'}), 'payload': canonical(row['payload'])})
            return records, self._parquet(dataset, records)
        if dataset == 'forecast_inputs':
            rows = conn.execute("SELECT deployment_id,origin,result FROM forecasts s WHERE lane=%s AND NOT "
                                + receipts.exists_sql(dataset) + " ORDER BY origin LIMIT %s",
                                (lane, self.backend.uri, min(limit, 32))).fetchall()
            objects, refs = [], []
            for row in rows:
                path = Path(row['result']['input_archive']).resolve()
                allowed = (Path(self.settings.lake_dir) / 'gold' / 'forecast_inputs').resolve()
                if not path.is_relative_to(allowed):
                    raise ValueError('FORECAST_INPUT_OUTSIDE_ARCHIVE_DIRECTORY')
                with np.load(path, allow_pickle=False) as data:
                    shape = list(data['inputs'].shape)
                    if len(shape) != 4 or not np.isfinite(data['inputs']).all():
                        raise ValueError('INVALID_FORECAST_INPUT_TENSOR')
                obj = self._object(dataset, path, 1, [row['origin']], {'shape': shape})
                objects.append(obj)
                refs.append({'deployment_id': row['deployment_id'], 'origin': row['origin'],
                             'input_object_id': obj['object_id'], 'input_path': str(path)})
            return refs, objects
        raise ValueError('UNKNOWN_LAKE_DATASET')

    def _finish(self, conn, manifest, receipts):
        missing = [obj for obj in manifest['add'] if not (self.stage / (
            obj['sha256'] + '.' + obj['metadata']['format'])).exists()]
        if missing and receipts:
            if manifest['dataset'] == 'forecast_inputs':
                for ref in receipts:
                    for obj in missing:
                        if obj['object_id'] == ref['input_object_id'] and Path(ref['input_path']).exists():
                            shutil.copyfile(ref['input_path'], self.stage / (obj['sha256'] + '.npz'))
            else:
                self._parquet(manifest['dataset'], receipts)
        for obj in manifest['add']:
            path = self._local(obj)
            self.backend.put_verified(obj['key'], path, obj['sha256'])
        payload = canonical(manifest).encode()
        path = self.stage / (manifest['commit_id'] + '.json')
        path.write_bytes(payload)
        checksum = sha256_file(path)
        key = manifest_key(manifest['dataset'], manifest['lane'], manifest['commit_id'])
        self.backend.put_verified(key, path, checksum)
        # Source receipts, visibility and object verification are one PG commit.
        for obj in manifest['add']:
            conn.execute('UPDATE lake_objects SET verified_at=now() WHERE object_id=%s', (obj['object_id'],))
        conn.execute("UPDATE lake_commits SET state='COMMITTED',committed_at=now(),receipts='[]' "
                     "WHERE commit_id=%s AND state='PENDING'", (manifest['commit_id'],))
        catalog.acknowledge(conn, manifest, receipts)
        conn.commit()
        return manifest['commit_id']

    def _publish(self, conn, dataset, records, objects, remove=None):
        parent = catalog.latest(conn, self.backend.uri, dataset, self.settings.lane)
        active = {r['object_id'] for r in catalog.files(conn, parent['commit_id'])} if parent else set()
        objects = list({o['object_id']: o for o in objects}.values())
        added = [o for o in objects if o['object_id'] not in active]
        remove = sorted((set(remove or []) & active) - {o['object_id'] for o in objects})
        if not added and not remove:
            if parent:
                for obj in objects:
                    self.backend.put_verified(obj['key'], self._local(obj), obj['sha256'])
                catalog.acknowledge(conn, parent['manifest'], records)
                conn.commit()
                return parent['commit_id']
            return None
        manifest = {'format_version': 1, 'dataset': dataset, 'lane': self.settings.lane,
                    'bucket_uri': self.backend.uri, 'definition': DEFINITIONS[dataset],
                    'parent_id': parent['commit_id'] if parent else None,
                    'parent_manifest_sha256': parent['manifest_sha256'] if parent else None,
                    'add': added, 'remove': remove}
        manifest['commit_id'] = digest(manifest)
        key = manifest_key(dataset, self.settings.lane, manifest['commit_id'])
        checksum = digest_bytes(canonical(manifest).encode())
        catalog.record_pending(conn, manifest, key, checksum, records)
        conn.commit()
        return self._finish(conn, manifest, records)

    def cycle(self, datasets=None):
        if self.settings.lake_batch_rows < 1 or self.settings.lake_max_batches < 1:
            raise ValueError('LAKE_BATCH_LIMITS_MUST_BE_POSITIVE')
        report = {'bucket_uri': self.backend.uri, 'lane': self.settings.lane, 'commits': [], 'rows': 0}
        with self.store.connect() as conn:
            conn.execute('SELECT pg_advisory_lock(hashtext(%s))',
                         ('lake:' + self.backend.uri + ':' + self.settings.lane,))
            pending = conn.execute("SELECT manifest,receipts FROM lake_commits WHERE bucket_uri=%s AND lane=%s "
                                   "AND state='PENDING' ORDER BY created_at",
                                   (self.backend.uri, self.settings.lane)).fetchall()
            for row in pending:
                report['commits'].append(self._finish(conn, row['manifest'], row['receipts']))
            for dataset in (datasets if datasets is not None else (
                'image_manifests', 'counts', 'minute_features', 'minute_series_v1', 'forecast_inputs', 'forecasts'
            )):
                for _ in range(self.settings.lake_max_batches):
                    records, objects = self._select(conn, dataset)
                    if not records:
                        break
                    commit_id = self._publish(conn, dataset, records, objects)
                    report['rows'] += len(records)
                    report['commits'].append(commit_id)
        return report

    def select_files(self, dataset, commit_id=None, start=None, stop=None):
        return self.select_snapshot(dataset, commit_id, start, stop)[1]

    def select_snapshot(self, dataset, commit_id=None, start=None, stop=None):
        """Resolve the head and its file membership together so readers can report the exact commit."""
        with self.store.connect() as conn:
            if commit_id is None:
                row = catalog.latest(conn, self.backend.uri, dataset, self.settings.lane)
            else:
                row = conn.execute("SELECT * FROM lake_commits WHERE commit_id=%s AND dataset=%s "
                                   "AND bucket_uri=%s AND lane=%s AND state='COMMITTED'",
                                   (commit_id, dataset, self.backend.uri, self.settings.lane)).fetchone()
            if not row:
                return None, []
            return row['commit_id'], [o for o in catalog.files(conn, row['commit_id'])
                    if (start is None or o['metadata']['time_max'] >= start)
                    and (stop is None or o['metadata']['time_min'] < stop)]

    def read(self, dataset, commit_id=None, start=None, stop=None, cameras=None, max_rows=200000):
        return self._read_files(dataset, self.select_files(dataset, commit_id, start, stop),
                                start, stop, cameras, max_rows)

    def _read_files(self, dataset, objects, start=None, stop=None, cameras=None, max_rows=200000):
        if dataset not in SCHEMAS_BY_DATASET:
            raise ValueError('USE_LAKE_FILES_OR_FETCH_FOR_NON_PARQUET_DATASET')
        records, revisions, total, size = {}, {}, 0, 0
        for obj in objects:
            for batch in pq.ParquetFile(self._local(obj)).iter_batches(batch_size=256):
                for row in batch.to_pylist():
                    total += 1
                    if total > max_rows:
                        raise ValueError('LAKE_READ_ROW_CAP_EXCEEDED_NARROW_TIME_RANGE')
                    value = row.get('captured_at', row.get('minute_end', row.get('origin')))
                    epoch = int(value.timestamp()) if isinstance(value, datetime) else int(value)
                    if start is not None and epoch < start or stop is not None and epoch >= stop:
                        continue
                    if cameras and row.get('camera_id') not in cameras:
                        continue
                    key = tuple(row[k] for k in catalog.KEYS[dataset])
                    previous = records.get(key)
                    size += len(canonical(catalog.json_safe(row)))
                    if size > 64 * 1024 * 1024:
                        raise ValueError('LAKE_READ_BYTE_CAP_EXCEEDED_NARROW_TIME_RANGE')
                    if dataset in receipts.MINUTE_DATASETS:
                        version_key = (*key, row['revision'])
                        fingerprint = digest([row[k] for k in MINUTE_REVISION_FIELDS])
                        if version_key in revisions and revisions[version_key] != fingerprint:
                            raise ValueError('CONFLICTING_MINUTE_REVISION')
                        revisions[version_key] = fingerprint
                        if dataset == 'minute_series_v1' and row['missing'] != (row['counts'] is None):
                            raise ValueError('GOLD_MISSING_FLAG_MISMATCH')
                    if previous is not None and dataset not in receipts.MINUTE_DATASETS:
                        ignored = {'delivery_id'} if dataset == 'image_manifests' else set()
                        if catalog.json_safe({k: v for k, v in previous.items() if k not in ignored}) != catalog.json_safe(
                            {k: v for k, v in row.items() if k not in ignored}
                        ):
                            raise ValueError('CONFLICTING_LOGICAL_LAKE_KEY')
                    if previous is None or row.get('revision', 0) > previous.get('revision', 0):
                        records[key] = row
        return list(records.values())

    def read_minutes(self, commit_id=None, start=None, stop=None, cameras=None):
        return self.read(self.settings.lake_minute_dataset, commit_id, start, stop, cameras)

    def backfill_minutes(self, commit_id, start=None, stop=None, cameras=None):
        """Publish bounded, verified legacy snapshot rows into Gold without changing live features."""
        if self.settings.lake_batch_rows < 1:
            raise ValueError('LAKE_BATCH_LIMITS_MUST_BE_POSITIVE')
        with self.store.connect() as conn:
            conn.execute('SELECT pg_advisory_lock(hashtext(%s))',
                         ('lake:' + self.backend.uri + ':' + self.settings.lane,))
            if conn.execute("SELECT 1 FROM lake_commits WHERE bucket_uri=%s AND lane=%s AND state='PENDING'",
                            (self.backend.uri, self.settings.lane)).fetchone():
                raise ValueError('FINISH_PENDING_COMMITS_BEFORE_BACKFILL')
            objects = self.select_files('minute_features', commit_id, start, stop)
            if not objects:
                raise ValueError('LEGACY_MINUTE_SNAPSHOT_NOT_FOUND_IN_SCOPE')
            rows = self._read_files('minute_features', objects, start, stop, cameras)
            commits = []
            for index in range(0, len(rows), self.settings.lake_batch_rows):
                batch = rows[index:index + self.settings.lake_batch_rows]
                commits.append(self._publish(conn, 'minute_series_v1', batch,
                                             self._parquet('minute_series_v1', batch)))
            return {'source_commit_id': commit_id, 'dataset': 'minute_series_v1',
                    'rows': len(rows), 'commits': commits}

    def verify_minutes(self, start=None, stop=None, cameras=None):
        """Shadow gate: compare pinned snapshot values and reject unpublished current revisions."""
        with self.store.connect() as conn:
            conn.execute('SELECT pg_advisory_lock(hashtext(%s))',
                         ('lake:' + self.backend.uri + ':' + self.settings.lane,))
            heads = {name: catalog.latest(conn, self.backend.uri, name, self.settings.lane)
                     for name in receipts.MINUTE_DATASETS}
            if not all(heads.values()):
                raise ValueError('BOTH_MINUTE_DATASET_HEADS_REQUIRED')
            logical = {}
            for name, head in heads.items():
                rows = self.read(name, head['commit_id'], start, stop, cameras)
                logical[name] = {canonical([row[k] for k in catalog.KEYS[name]]):
                                 [row[k] for k in ('revision', 'counts', 'valid_images', 'error_images',
                                                  'span_seconds', 'eligible')] for row in rows}
            if not logical['minute_features']:
                raise ValueError('NO_MINUTE_ROWS_TO_VERIFY')
            if logical['minute_features'] != logical['minute_series_v1']:
                raise ValueError('SILVER_GOLD_MINUTE_MISMATCH')
            where = "s.lane=%s AND (%s::bigint IS NULL OR s.minute_end>=%s) "
            where += "AND (%s::bigint IS NULL OR s.minute_end<%s) "
            where += "AND (%s::text[] IS NULL OR s.camera_id=ANY(%s))"
            params = (self.settings.lane, start, start, stop, stop, cameras, cameras)
            pending = conn.execute("SELECT count(*) AS n FROM minute_features s WHERE " + where +
                                   " AND (NOT " + receipts.exists_sql('minute_features') + " OR NOT " +
                                   receipts.exists_sql('minute_series_v1') + ")",
                                   (*params, self.backend.uri, self.backend.uri)).fetchone()['n']
            dirty = conn.execute("SELECT count(*) AS n FROM dirty_minutes s WHERE " + where,
                                 params).fetchone()['n']
            if pending or dirty:
                raise ValueError('UNPUBLISHED_OR_DIRTY_MINUTE_REVISIONS')
            return {'passed': True, 'rows': len(logical['minute_series_v1']),
                    'logical_sha256': digest(logical['minute_series_v1']),
                    'heads': {name: head['commit_id'] for name, head in heads.items()},
                    'bucket_uri': self.backend.uri, 'lane': self.settings.lane}

    def restore(self, dataset, commit_id):
        # Read the immutable, self-addressed chain before inserting any catalog state.
        chain, wanted = [], commit_id
        expected_sha = None
        while wanted:
            with tempfile.TemporaryDirectory(dir=self.root) as directory:
                path = Path(directory) / 'manifest.json'
                self.backend.download(manifest_key(dataset, self.settings.lane, wanted), path)
                if expected_sha and sha256_file(path) != expected_sha:
                    raise ValueError('PARENT_MANIFEST_CHECKSUM_MISMATCH')
                m = json.loads(path.read_text())
                if m['commit_id'] != wanted or digest({k: v for k, v in m.items() if k != 'commit_id'}) != wanted:
                    raise ValueError('MANIFEST_CONTENT_ID_MISMATCH')
                if m['bucket_uri'] != self.backend.uri or m['dataset'] != dataset or m['lane'] != self.settings.lane:
                    raise ValueError('MANIFEST_SCOPE_MISMATCH')
                if m['definition'] != DEFINITIONS[dataset] or m['format_version'] != 1:
                    raise ValueError('UNSUPPORTED_MANIFEST_SCHEMA')
                if wanted in {x[0]['commit_id'] for x in chain}:
                    raise ValueError('CYCLIC_MANIFEST_CHAIN')
                chain.append((m, sha256_file(path)))
                wanted, expected_sha = m['parent_id'], m['parent_manifest_sha256']
        with self.store.connect() as conn:
            conn.execute('SELECT pg_advisory_lock(hashtext(%s))',
                         ('lake:' + self.backend.uri + ':' + self.settings.lane,))
            for m, checksum in reversed(chain):
                for obj in m['add']:
                    self.backend.verified_download(safe_key(obj['key']), self.stage / (
                        obj['sha256'] + '.' + obj['metadata']['format']), obj['sha256'])
                catalog.record_pending(conn, m, manifest_key(dataset, self.settings.lane, m['commit_id']),
                                       checksum, [])
                for obj in m['add']:
                    conn.execute('UPDATE lake_objects SET verified_at=now() WHERE object_id=%s', (obj['object_id'],))
                conn.execute("UPDATE lake_commits SET state='COMMITTED',receipts='[]',"
                             "committed_at=coalesce(committed_at,now()) WHERE commit_id=%s", (m['commit_id'],))
            conn.commit()
        return {'restored_commits': len(chain), 'commit_id': commit_id}

    def compact(self, dataset, max_objects=32, max_rows=200000, date=None):
        with self.store.connect() as conn:
            conn.execute('SELECT pg_advisory_lock(hashtext(%s))',
                         ('lake:' + self.backend.uri + ':' + self.settings.lane,))
            pending = conn.execute("SELECT 1 FROM lake_commits WHERE bucket_uri=%s AND lane=%s AND state='PENDING'",
                                   (self.backend.uri, self.settings.lane)).fetchone()
            if pending:
                raise ValueError('FINISH_PENDING_COMMITS_BEFORE_COMPACTION')
            parent = catalog.latest(conn, self.backend.uri, dataset, self.settings.lane)
            if not parent:
                return {'compacted': 0}
            objects = catalog.files(conn, parent['commit_id'])
            partitions = defaultdict(list)
            for obj in objects:
                day = datetime.fromtimestamp(obj['metadata']['time_min'], timezone.utc).strftime('%Y-%m-%d')
                partitions[day].append(obj)
            eligible = [day for day in sorted(partitions) if len(partitions[day]) > 1 and (date is None or day == date)]
            objects = partitions[eligible[0]][:max_objects] if eligible else []
            if len(objects) < 2:
                return {'compacted': 0}
            if len(objects) > max_objects or sum(o['rows'] for o in objects) > max_rows:
                raise ValueError('COMPACTION_CAP_EXCEEDED_USE_SMALLER_TIME_PARTITIONS')
            records = self._read_files(dataset, objects, max_rows=max_rows)
            added = self._parquet(dataset, records)
            commit_id = self._publish(conn, dataset, [], added, [o['object_id'] for o in objects])
            return {'compacted': len(objects), 'rows': len(records), 'commit_id': commit_id}

    def import_manifest(self, uri, checksum):
        cache = SourceCache(self.root / 'source-cache', max_bytes=64 * 1024 * 1024)
        path = cache.get(uri, checksum)
        records, commits = [], []
        with self.store.connect() as conn:
            conn.execute('SELECT pg_advisory_lock(hashtext(%s))',
                         ('lake:' + self.backend.uri + ':' + self.settings.lane,))
            for row in manifest_rows(path):
                image = from_legacy(row)
                records.append({'lane': self.settings.lane, 'delivery_id': None,
                                **image.model_dump(exclude={'schema_version'}),
                                'payload': canonical(image.model_dump(mode='json'))})
                if len(records) >= self.settings.lake_batch_rows:
                    commits.append(self._publish(conn, 'image_manifests', [], self._parquet('image_manifests', records)))
                    records = []
            if records:
                commits.append(self._publish(conn, 'image_manifests', [], self._parquet('image_manifests', records)))
        return {'commits': commits}


def digest_bytes(value):
    import hashlib
    return hashlib.sha256(value).hexdigest()
