import argparse
import hashlib
import json
import time
from collections import defaultdict
from datetime import timedelta
from pathlib import Path

import pyarrow.parquet as pq

from traffic_platform.contracts import utc
from traffic_platform.image_index import FIELDS, ImageIndex, validate_record, verify_manifest
from traffic_platform.settings import Settings
from traffic_platform.sources import sha256_file
from traffic_platform.store import Store

parser = argparse.ArgumentParser(description='Read back every PostgreSQL image-index field and record hash against verified Parquet parts.')
parser.add_argument('--workdir', type=Path, default=Path('data/inventory-28/build'))
work = parser.parse_args().workdir
manifest = json.loads((work / 'manifest.json').read_text())
verify_manifest(manifest)
settings = Settings.env()
store = Store(settings.database_url)
inventory = manifest['inventory_id']
checked, digests = 0, defaultdict(hashlib.sha256)
begin = time.monotonic()
with store.connect() as conn:
    conn.execute('SET TRANSACTION READ ONLY')
    with conn.cursor(name='verify_image_inventory') as cursor:
        cursor.itersize = 5000
        cursor.execute('SELECT part_number,' + ','.join(FIELDS) +
                       ' FROM lake_image_index WHERE inventory_id=%s ORDER BY part_number,captured_at,camera_id,image_id',
                       (inventory,))
        actual_rows = iter(cursor)
        for part in manifest['parts']:
            path = work / part['index']['path']
            assert sha256_file(path) == part['index']['sha256']
            for batch in pq.ParquetFile(path).iter_batches(batch_size=5000):
                for expected in batch.to_pylist():
                    actual = next(actual_rows)
                    assert actual['part_number'] == part['number']
                    validate_record(actual)
                    assert {key: actual[key] for key in FIELDS} == expected
                    digests[part['number']].update(actual['record_sha256'].encode())
                    checked += 1
            print(json.dumps({'stage': 'full_pg_readback', 'part': part['number'], 'checked': checked}), flush=True)
        assert next(actual_rows, None) is None
assert checked == manifest['report']['images']
index = ImageIndex(store, settings)
latencies, returned = [], []
for camera in manifest['report']['cameras']:
    start = utc(camera['first_at'])
    at = time.monotonic()
    rows = index.query(inventory, camera['camera_id'], start, start + timedelta(hours=1), 20)
    latencies.append(1000 * (time.monotonic() - at))
    assert rows
    returned.append({'camera_id': camera['camera_id'], 'rows': len(rows), 'first_image_id': rows[0]['image_id']})
result = {'passed': True, 'inventory_id': inventory, 'verified_rows': checked,
          'checked_every_scalar_and_record_hash': True,
          'part_logical_sha256': {str(key): value.hexdigest() for key, value in digests.items()},
          'elapsed_seconds': time.monotonic() - begin, 'query_latency_ms': latencies,
          'camera_query_readbacks': returned}
path = work / 'pg-readback.json'
path.write_text(json.dumps(result, indent=2) + '\n')
print(json.dumps({'passed': True, 'rows': checked, 'camera_queries': len(returned),
                  'elapsed_seconds': result['elapsed_seconds']}), flush=True)
