"""Queryable PG materialization of frozen Bronze image inventories and existing counts."""

import json
import tempfile
from pathlib import Path

import pyarrow.parquet as pq
from psycopg.types.json import Jsonb

from . import lake_catalog as catalog
from .contracts import ImageEvent, canonical, digest, utc
from .image_inventory import INDEX_SCHEMA, require, save_json, workspace
from .lake_service import Lake
from .lake_storage import ObjectStore, safe_key
from .sources import sha256_file

SCHEMA = """
CREATE TABLE IF NOT EXISTS lake_image_inventories (
 inventory_id text PRIMARY KEY, bucket_uri text NOT NULL,lane text NOT NULL,
 manifest_sha256 text NOT NULL,manifest jsonb NOT NULL,state text NOT NULL CHECK(state IN ('PENDING','COMMITTED')),
 recovery_key text,recovery_sha256 text,created_at timestamptz NOT NULL DEFAULT now(),completed_at timestamptz
);
CREATE TABLE IF NOT EXISTS lake_image_inventory_parts (
 inventory_id text NOT NULL REFERENCES lake_image_inventories(inventory_id),number integer NOT NULL,
 rows bigint NOT NULL,index_key text NOT NULL,index_sha256 text NOT NULL,index_bytes bigint NOT NULL,
 bronze_commit_id text NOT NULL REFERENCES lake_commits(commit_id),bronze_object_id text NOT NULL REFERENCES lake_objects(object_id),
 PRIMARY KEY(inventory_id,number)
);
CREATE TABLE IF NOT EXISTS lake_image_index (
 inventory_id text NOT NULL,part_number integer NOT NULL,image_id text NOT NULL,camera_id text NOT NULL,
 captured_at timestamptz NOT NULL,image_uri text NOT NULL,image_sha256 text,row_index bigint,image_column text,
 checksum_origin text NOT NULL,expected_bytes bigint,count_run_id text NOT NULL,count_file_row bigint NOT NULL,
 counts integer[],status text NOT NULL,error text,max_det_reached boolean NOT NULL,record_sha256 text NOT NULL,
 PRIMARY KEY(inventory_id,image_id),
 FOREIGN KEY(inventory_id,part_number) REFERENCES lake_image_inventory_parts(inventory_id,number),
 CHECK((status='ok' AND array_length(counts,1)=4 AND error IS NULL)
    OR (status='error' AND counts IS NULL AND error IS NOT NULL)),
 CHECK((row_index IS NULL)=(image_column IS NULL))
);
CREATE INDEX IF NOT EXISTS lake_image_camera_time ON lake_image_index(inventory_id,camera_id,captured_at,image_id);
CREATE INDEX IF NOT EXISTS lake_image_part ON lake_image_index(inventory_id,part_number);
ALTER TABLE lake_image_inventories ADD COLUMN IF NOT EXISTS storage_mode text NOT NULL DEFAULT 'managed';
ALTER TABLE lake_image_inventories ADD COLUMN IF NOT EXISTS source_provenance jsonb;
ALTER TABLE lake_image_inventory_parts ALTER COLUMN bronze_commit_id DROP NOT NULL;
ALTER TABLE lake_image_inventory_parts ALTER COLUMN bronze_object_id DROP NOT NULL;
ALTER TABLE lake_image_inventory_parts ALTER COLUMN index_key DROP NOT NULL;
"""
FIELDS = INDEX_SCHEMA.names


def verify_manifest(manifest):
    require(manifest['schema_version'] == 1 and digest({k: v for k, v in manifest.items() if k != 'manifest_sha256'})
            == manifest['manifest_sha256'], 'IMAGE_INVENTORY_MANIFEST_CHECKSUM_MISMATCH')
    require(manifest['inventory_id'] == digest([manifest['config'], manifest['cohort_id']]), 'IMAGE_INVENTORY_ID_MISMATCH')
    require([p['number'] for p in manifest['parts']] == list(range(len(manifest['parts'])))
            and sum(p['rows'] for p in manifest['parts']) == manifest['report']['images'], 'IMAGE_INVENTORY_PART_COUNTS')


def validate_record(row):
    image = ImageEvent(**{key: row[key] for key in ('image_id', 'camera_id', 'captured_at', 'image_uri',
                                                   'image_sha256', 'row_index', 'image_column')})
    value = {k: row[k] for k in FIELDS if k != 'record_sha256'}
    value['captured_at'] = image.model_dump(mode='json')['captured_at']
    require(digest(value) == row['record_sha256'], 'IMAGE_INDEX_RECORD_CHECKSUM_MISMATCH')
    require(row['checksum_origin'] in ('inference_bytes', 'source_manifest', 'unavailable')
            and ((row['checksum_origin'] == 'unavailable') == (row['image_sha256'] is None)), 'IMAGE_INDEX_CHECKSUM_ORIGIN')
    require(row['status'] in ('ok', 'error') and row['count_file_row'] >= 0, 'IMAGE_INDEX_INVALID_COUNT_LOCATOR')
    if row['status'] == 'ok':
        require(row['error'] is None and row['counts'] is not None and len(row['counts']) == 4
                and all(type(v) is int and 0 <= v <= 2147483647 for v in row['counts']), 'IMAGE_INDEX_INVALID_COUNTS')
    else:
        require(row['counts'] is None and bool(row['error']), 'IMAGE_INDEX_ERROR_MUST_HAVE_NULL_COUNTS')


class ImageIndex:
    def __init__(self, store, settings, backend=None):
        self.store, self.settings = store, settings
        self.backend = backend or ObjectStore(settings.lake_bucket_uri)
        self.lake = Lake(store, settings, self.backend)

    def migrate(self):
        # Additive catalog/index migration only; do not activate collectors, Gold writers or retention.
        from .store import SCHEMA as BASE_SCHEMA
        from .live_image_index import SCHEMA as LIVE_IMAGE_SCHEMA
        with self.store.connect() as conn:
            conn.execute('SELECT pg_advisory_xact_lock(911202601)')
            conn.execute(BASE_SCHEMA)
            conn.execute(catalog.SCHEMA)
            conn.execute(SCHEMA)
            conn.execute(LIVE_IMAGE_SCHEMA)

    def _job(self, conn, manifest):
        verify_manifest(manifest)
        require(self.settings.lane == manifest['config'].get('lane', 'live'), 'IMAGE_INVENTORY_LANE_MISMATCH')
        identity = manifest['inventory_id']
        conn.execute('INSERT INTO lake_image_inventories(inventory_id,bucket_uri,lane,manifest_sha256,manifest,state) '
                     "VALUES(%s,%s,%s,%s,%s,'PENDING') ON CONFLICT DO NOTHING",
                     (identity, self.backend.uri, self.settings.lane, manifest['manifest_sha256'], Jsonb(manifest)))
        old = conn.execute('SELECT * FROM lake_image_inventories WHERE inventory_id=%s', (identity,)).fetchone()
        require(old['bucket_uri'] == self.backend.uri and old['lane'] == self.settings.lane
                and old['manifest'] == manifest, 'IMAGE_INVENTORY_IDENTITY_CONFLICT')
        return old

    def _load_part(self, conn, manifest, part, path, remote):
        inventory = manifest['inventory_id']
        old = conn.execute('SELECT * FROM lake_image_inventory_parts WHERE inventory_id=%s AND number=%s',
                           (inventory, part['number'])).fetchone()
        if old:
            n = conn.execute('SELECT count(*) AS n FROM lake_image_index WHERE inventory_id=%s AND part_number=%s',
                             (inventory, part['number'])).fetchone()['n']
            require(n == old['rows'] == part['rows'] and old['index_sha256'] == part['index']['sha256'],
                    'IMAGE_INDEX_PART_RECEIPT_MISMATCH')
            return
        require(sha256_file(path) == part['index']['sha256'], 'IMAGE_INDEX_FILE_CHECKSUM_MISMATCH')
        file = pq.ParquetFile(path)
        require(file.schema_arrow.equals(INDEX_SCHEMA) and file.metadata.num_rows == part['rows'], 'IMAGE_INDEX_FILE_SCHEMA')
        if remote['bronze_commit_id'] is not None:
            visible = conn.execute("SELECT 1 FROM lake_commits WHERE commit_id=%s AND bucket_uri=%s AND lane=%s "
                                   "AND dataset='image_manifests' AND state='COMMITTED'",
                                   (remote['bronze_commit_id'], self.backend.uri, self.settings.lane)).fetchone()
            require(visible, 'IMAGE_INDEX_REQUIRES_COMMITTED_BRONZE')
            require(remote['bronze_object_id'] in {r['object_id'] for r in catalog.files(conn, remote['bronze_commit_id'])},
                    'IMAGE_INDEX_BRONZE_OBJECT_NOT_IN_SNAPSHOT')
        else:
            job = conn.execute('SELECT storage_mode,source_provenance FROM lake_image_inventories WHERE inventory_id=%s',
                               (inventory,)).fetchone()
            require(job['storage_mode'] == 'reference' and job['source_provenance'], 'IMAGE_INDEX_VERIFIED_SOURCE_REQUIRED')
        conn.execute('INSERT INTO lake_image_inventory_parts VALUES(%s,%s,%s,%s,%s,%s,%s,%s)',
                     (inventory, part['number'], part['rows'], remote['index_key'], part['index']['sha256'],
                      part['index']['bytes'], remote['bronze_commit_id'], remote['bronze_object_id']))
        conn.execute('CREATE TEMP TABLE IF NOT EXISTS image_index_stage (LIKE lake_image_index) ON COMMIT DELETE ROWS')
        columns = 'inventory_id,part_number,' + ','.join(FIELDS)
        cameras = {r['camera_id'] for r in manifest['report']['cameras']}
        with conn.cursor() as cursor:
            with cursor.copy('COPY image_index_stage(' + columns + ') FROM STDIN') as copy:
                for batch in file.iter_batches(batch_size=5000):
                    for row in batch.to_pylist():
                        validate_record(row)
                        require(row['camera_id'] in cameras and row['count_run_id'] in manifest['count_sources'],
                                'IMAGE_INDEX_ROW_OUTSIDE_INVENTORY')
                        copy.write_row((inventory, part['number'], *(row[k] for k in FIELDS)))
        conn.execute('INSERT INTO lake_image_index(' + columns + ') SELECT ' + columns +
                     ' FROM image_index_stage ON CONFLICT DO NOTHING')
        mismatch = conn.execute('SELECT 1 FROM image_index_stage s JOIN lake_image_index i '
                                'ON i.inventory_id=s.inventory_id AND i.image_id=s.image_id '
                                'WHERE i.record_sha256<>s.record_sha256 OR i.part_number<>s.part_number LIMIT 1').fetchone()
        require(mismatch is None, 'IMAGE_INDEX_IMMUTABLE_IMAGE_CONFLICT')
        count = conn.execute('SELECT count(*) AS n FROM lake_image_index WHERE inventory_id=%s AND part_number=%s',
                             (inventory, part['number'])).fetchone()['n']
        require(count == part['rows'], 'IMAGE_INDEX_DUPLICATE_IMAGES_IN_PART')

    def _complete(self, conn, manifest, key, checksum):
        identity = manifest['inventory_id']
        counts = conn.execute("SELECT count(*) AS n,count(*) FILTER(WHERE status='error') AS errors,"
                              'count(DISTINCT camera_id) AS cameras FROM lake_image_index WHERE inventory_id=%s',
                              (identity,)).fetchone()
        require(counts == {'n': manifest['report']['images'], 'errors': manifest['report']['errors'],
                           'cameras': len(manifest['report']['cameras'])}, 'IMAGE_INDEX_FINAL_RECONCILIATION_FAILED')
        conn.execute("UPDATE lake_image_inventories SET state='COMMITTED',recovery_key=%s,recovery_sha256=%s,"
                     'completed_at=coalesce(completed_at,clock_timestamp()) WHERE inventory_id=%s', (key, checksum, identity))
        conn.execute('INSERT INTO lake_sources(source_id,uri,kind,metadata) VALUES(%s,%s,%s,%s) ON CONFLICT DO NOTHING',
                     ('inventory-28-' + identity[:16], self.backend.uri + '/' + key, 'manifest',
                      Jsonb({'inventory_id': identity, 'inventory_complete': True,
                             'scope': manifest['scope'], 'images': counts['n'], 'camera_count': counts['cameras'],
                             'manifest_sha256': checksum})))

    def publish(self, workdir, limit_parts=None):
        require(limit_parts is None or limit_parts > 0, 'IMAGE_INVENTORY_INVALID_PART_LIMIT')
        with workspace(workdir) as work:
            manifest = json.loads((work / 'manifest.json').read_text())
            verify_manifest(manifest)
            self.migrate()
            inventory = manifest['inventory_id']
            with self.store.connect() as conn:
                conn.execute('SELECT pg_advisory_lock(hashtext(%s))',
                             ('lake:' + self.backend.uri + ':' + self.settings.lane,))
                job = self._job(conn, manifest)
                require(job['storage_mode'] == 'managed', 'IMAGE_INVENTORY_REFERENCE_MODE_REQUIRES_EXPLICIT_MATERIALIZATION')
                conn.commit()
                done = 0
                for part in manifest['parts']:
                    old = conn.execute('SELECT * FROM lake_image_inventory_parts WHERE inventory_id=%s AND number=%s',
                                       (inventory, part['number'])).fetchone()
                    if old:
                        self._load_part(conn, manifest, part, work / part['index']['path'], old)
                        conn.commit()
                        continue
                    if limit_parts is not None and done >= limit_parts:
                        return {'inventory_id': inventory, 'state': 'PENDING', 'new_parts': done}
                    bronze, index = work / part['bronze']['path'], work / part['index']['path']
                    require(sha256_file(bronze) == part['bronze']['sha256'], 'IMAGE_BRONZE_CHECKSUM_MISMATCH')
                    require(sha256_file(index) == part['index']['sha256'], 'IMAGE_INDEX_FILE_CHECKSUM_MISMATCH')
                    obj = self.lake._object('image_manifests', bronze, part['rows'],
                                            [utc(part['time_min']).timestamp(), utc(part['time_max']).timestamp()])
                    commit = self.lake._publish(conn, 'image_manifests', [], [obj])
                    index_key = f"indexes/image_inventory/{inventory}/{part['index']['sha256']}.parquet"
                    self.backend.put_verified(index_key, index, part['index']['sha256'])
                    remote = {'index_key': index_key, 'bronze_commit_id': commit, 'bronze_object_id': obj['object_id']}
                    self._load_part(conn, manifest, part, index, remote)
                    conn.commit()
                    done += 1
                    print(json.dumps({'stage': 'image_index', 'part': part['number'], 'rows': part['rows']}), flush=True)
                    # Each artifact is verified remotely and no longer needs to occupy staging.
                    self.lake._local(obj).unlink(missing_ok=True)
                parts = conn.execute('SELECT * FROM lake_image_inventory_parts WHERE inventory_id=%s ORDER BY number',
                                     (inventory,)).fetchall()
                head = catalog.latest(conn, self.backend.uri, 'image_manifests', self.settings.lane)['commit_id']
                root = {'schema_version': 1, 'bucket_uri': self.backend.uri, 'lane': self.settings.lane,
                        'manifest': manifest, 'parts': parts, 'bronze_head': head}
                checksum = digest(root)
                key = f'indexes/image_inventory/{inventory}/{checksum}.json'
                path = work / 'recovery.json'
                path.write_text(canonical(root))
                self.backend.put_verified(key, path, checksum)
                self._complete(conn, manifest, key, checksum)
                conn.commit()
                result = {'inventory_id': inventory, 'state': 'COMMITTED', 'images': manifest['report']['images'],
                          'errors': manifest['report']['errors'], 'parts': len(parts), 'recovery_key': key,
                          'recovery_sha256': checksum, 'already_committed': job['state'] == 'COMMITTED'}
                save_json(work / 'publication.json', result)
                return result

    def restore(self, key, checksum):
        safe_key(key)
        self.migrate()
        with tempfile.TemporaryDirectory(dir=self.lake.root) as directory:
            path = self.backend.verified_download(key, Path(directory) / 'root.json', checksum)
            root = json.loads(path.read_text())
            require(root['bucket_uri'] == self.backend.uri and root['lane'] == self.settings.lane, 'IMAGE_INDEX_RESTORE_SCOPE')
            manifest = root['manifest']
            verify_manifest(manifest)
            self.lake.restore('image_manifests', root['bronze_head'])
            with self.store.connect() as conn:
                conn.execute('SELECT pg_advisory_lock(hashtext(%s))',
                             ('lake:' + self.backend.uri + ':' + self.settings.lane,))
                self._job(conn, manifest)
                conn.commit()
                for part, remote in zip(manifest['parts'], root['parts'], strict=True):
                    require(remote['number'] == part['number'] and remote['index_sha256'] == part['index']['sha256'],
                            'IMAGE_INDEX_RESTORE_PART_MISMATCH')
                    local = self.backend.verified_download(remote['index_key'], Path(directory) / 'part.parquet', remote['index_sha256'])
                    self._load_part(conn, manifest, part, local, remote)
                    conn.commit()
                self._complete(conn, manifest, key, checksum)
                conn.commit()
            return {'inventory_id': manifest['inventory_id'], 'restored': True, 'images': manifest['report']['images']}

    def publish_reference(self, workdir, source_dir=None, limit_parts=None):
        """Build the query index from immutable HF source manifests, without duplicating HF storage.

        Locally normalized Bronze/cache shards are verified before COPY. Recovery rebuilds them
        from the pinned campaign/source/count files rather than a new private bucket copy.
        """
        from .sources import SourceCache
        with workspace(workdir) as work:
            manifest = json.loads((work / 'manifest.json').read_text())
            verify_manifest(manifest)
            config = manifest['config']
            base = f"hf://datasets/{config['repo_id']}@{config['revision']}/"
            if source_dir:
                campaign_path = Path(source_dir) / 'campaign.json'
                require(sha256_file(campaign_path) == config['campaign_sha256'], 'IMAGE_INDEX_SOURCE_CAMPAIGN_CHECKSUM')
            else:
                campaign_path = SourceCache(work / 'source-proof', max_bytes=64 * 1024 * 1024).get(
                    base + 'campaign.json', config['campaign_sha256'])
            campaign = json.loads(campaign_path.read_text())
            require(campaign['final'] and campaign['total_observations'] == manifest['report']['images']
                    and campaign['weights_sha256'] == config['weights_sha256'], 'IMAGE_INDEX_SOURCE_CAMPAIGN_MISMATCH')
            for run_id, source in manifest['count_sources'].items():
                expected = campaign['files']['data/' + run_id + '.parquet']
                require(source == {'uri': base + 'data/' + run_id + '.parquet', **expected}, 'IMAGE_INDEX_COUNTS_SOURCE_MISMATCH')
            provenance = {'campaign_uri': base + 'campaign.json', 'campaign_sha256': config['campaign_sha256'],
                          'config': config, 'cohort_id': manifest['cohort_id'],
                          'normalized_manifest_sha256': manifest['manifest_sha256'],
                          'source_manifests': {run['run_id']: {'uri': base + 'source_manifests/' + run['run_id'] + '.parquet',
                            **campaign['files']['source_manifests/' + run['run_id'] + '.parquet']} for run in campaign['runs']},
                          'count_sources': manifest['count_sources'],
                          'recovery': 'rebuild from pinned source/count manifests using config/image-inventory-28.json',
                          'normalized_private_copy': 'incomplete; reference mode does not require a duplicate copy'}
            self.migrate()
            identity = manifest['inventory_id']
            with self.store.connect() as conn:
                conn.execute('SELECT pg_advisory_lock(hashtext(%s))',
                             ('lake:' + self.backend.uri + ':' + self.settings.lane,))
                self._job(conn, manifest)
                conn.execute("UPDATE lake_image_inventories SET storage_mode='reference',source_provenance=%s "
                             'WHERE inventory_id=%s', (Jsonb(provenance), identity))
                conn.commit()
                loaded = 0
                for part in manifest['parts']:
                    old = conn.execute('SELECT 1 FROM lake_image_inventory_parts WHERE inventory_id=%s AND number=%s',
                                       (identity, part['number'])).fetchone()
                    if not old and limit_parts is not None and loaded >= limit_parts:
                        return {'inventory_id': identity, 'state': 'PENDING', 'storage_mode': 'reference'}
                    self._load_part(conn, manifest, part, work / part['index']['path'],
                                    {'index_key': None, 'bronze_commit_id': None, 'bronze_object_id': None})
                    conn.commit()
                    loaded += int(not old)
                    print(json.dumps({'stage': 'reference_image_index', 'part': part['number'], 'rows': part['rows']}), flush=True)
                self._complete(conn, manifest, base + 'campaign.json', config['campaign_sha256'])
                # The recovery pointer is an actual pinned source URI, not a nonexistent bucket object.
                conn.execute('UPDATE lake_sources SET uri=%s,metadata=metadata||%s::jsonb WHERE source_id=%s',
                             (base + 'campaign.json', Jsonb({'storage_mode': 'reference', **provenance}),
                              'inventory-28-' + identity[:16]))
                conn.commit()
                result = {'inventory_id': identity, 'state': 'COMMITTED', 'storage_mode': 'reference',
                          'images': manifest['report']['images'], 'errors': manifest['report']['errors'],
                          'parts': len(manifest['parts']), 'source_provenance': provenance,
                          'private_normalized_bronze_complete': False}
                save_json(work / 'publication-reference.json', result)
                return result

    def query(self, inventory_id, camera, start, stop, limit=100, after=None):
        require(1 <= limit <= 1000 and utc(start) < utc(stop), 'IMAGE_INDEX_QUERY_BOUNDS')
        with self.store.connect() as conn:
            job = conn.execute("SELECT * FROM lake_image_inventories WHERE inventory_id=%s AND bucket_uri=%s "
                               "AND lane=%s AND state='COMMITTED'", (inventory_id, self.settings.image_index_bucket_uri or self.backend.uri,
                                                                     self.settings.lane)).fetchone()
            if not job:
                raise KeyError('COMMITTED_IMAGE_INVENTORY_NOT_FOUND')
            clause, params = '', [inventory_id, camera, utc(start), utc(stop)]
            if after:
                clause = ' AND (i.captured_at,i.image_id)>(%s,%s)'
                params.extend([utc(after[0]), after[1]])
            rows = conn.execute('SELECT i.*,p.bronze_commit_id,p.bronze_object_id FROM lake_image_index i '
                                'JOIN lake_image_inventory_parts p ON p.inventory_id=i.inventory_id AND p.number=i.part_number '
                                'WHERE i.inventory_id=%s AND i.camera_id=%s AND i.captured_at>=%s AND i.captured_at<%s'
                                + clause + ' ORDER BY i.captured_at,i.image_id LIMIT %s', (*params, limit)).fetchall()
        for row in rows:
            validate_record(row)
            source = job['manifest']['count_sources'][row['count_run_id']]
            row['counts_uri'], row['counts_file_sha256'] = source['uri'], source['sha256']
            row['detector_id'] = job['manifest']['config']['detector_id']
            row['inventory_storage_mode'] = job['storage_mode']
            if job['storage_mode'] == 'reference':
                row['source_manifest'] = job['source_provenance']['source_manifests'][row['count_run_id']]
        return rows
