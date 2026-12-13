"""Operational upload receipts; catalog restore alone never recreates source acknowledgements."""

from psycopg.types.json import Jsonb

MINUTE_DATASETS = ('minute_features', 'minute_series_v1')
DATASETS = ('counts', *MINUTE_DATASETS, 'forecasts', 'forecast_inputs', 'image_manifests')

SCHEMA = """
CREATE TABLE IF NOT EXISTS lake_receipts (
 bucket_uri text NOT NULL, dataset text NOT NULL REFERENCES lake_datasets(name),
 lane text NOT NULL, source_key jsonb NOT NULL, revision bigint NOT NULL CHECK(revision>=0),
 commit_id text NOT NULL REFERENCES lake_commits(commit_id),
 object_id text REFERENCES lake_objects(object_id), verified_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(bucket_uri,dataset,lane,source_key,revision)
);
CREATE INDEX IF NOT EXISTS lake_receipt_sources ON lake_receipts(lane,dataset,source_key);
INSERT INTO platform_schema VALUES(3) ON CONFLICT DO NOTHING;
"""


def source_key(dataset, row):
    if dataset in MINUTE_DATASETS:
        return [row['camera_id'], row['detector_id'], int(row['minute_end'])]
    if dataset == 'counts':
        return [row['event_id']]
    if dataset in ('forecasts', 'forecast_inputs'):
        return [row['deployment_id'], int(row['origin'])]
    if dataset == 'image_manifests':
        return [row['image_id']]
    raise ValueError('UNKNOWN_RECEIPT_DATASET')


def key_sql(dataset, alias='s'):
    if alias not in ('s', 'c', 'o', 'f') or dataset not in DATASETS:
        raise ValueError('INVALID_RECEIPT_SQL_SCOPE')
    if dataset in MINUTE_DATASETS:
        return f'jsonb_build_array({alias}.camera_id,{alias}.detector_id,{alias}.minute_end)'
    if dataset == 'counts':
        return f'jsonb_build_array({alias}.event_id)'
    if dataset in ('forecasts', 'forecast_inputs'):
        return f'jsonb_build_array({alias}.deployment_id,{alias}.origin)'
    return f"jsonb_build_array({alias}.payload->>'image_id')"


def exists_sql(dataset, alias='s'):
    """One bucket bind parameter. Dataset/alias only come from the fixed allowlists above."""
    key = key_sql(dataset, alias)
    revision = f'{alias}.revision' if dataset in MINUTE_DATASETS else '0'
    return f"""EXISTS(SELECT 1 FROM lake_receipts r JOIN lake_commits k ON k.commit_id=r.commit_id
      WHERE r.bucket_uri=%s AND r.dataset='{dataset}' AND r.lane={alias}.lane
        AND r.source_key={key} AND r.revision={revision} AND k.state='COMMITTED'
        AND k.bucket_uri=r.bucket_uri AND k.dataset=r.dataset AND k.lane=r.lane)"""


def get(conn, bucket, dataset, lane, row):
    return conn.execute("SELECT r.* FROM lake_receipts r JOIN lake_commits k ON k.commit_id=r.commit_id "
                        "WHERE r.bucket_uri=%s AND r.dataset=%s AND r.lane=%s AND r.source_key=%s "
                        "AND r.revision=%s AND k.state='COMMITTED' AND k.bucket_uri=r.bucket_uri "
                        "AND k.dataset=r.dataset AND k.lane=r.lane",
                        (bucket, dataset, lane, Jsonb(source_key(dataset, row)),
                         int(row['revision']) if dataset in MINUTE_DATASETS else 0)).fetchone()


def acknowledge(conn, manifest, records):
    dataset = manifest['dataset']
    for row in records:
        if row.get('lane', manifest['lane']) != manifest['lane']:
            raise ValueError('RECEIPT_LANE_MISMATCH')
        conn.execute("INSERT INTO lake_receipts(bucket_uri,dataset,lane,source_key,revision,commit_id,object_id) "
                     "VALUES(%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                     (manifest['bucket_uri'], dataset, manifest['lane'], Jsonb(source_key(dataset, row)),
                      int(row['revision']) if dataset in MINUTE_DATASETS else 0,
                      manifest['commit_id'], row.get('input_object_id') if dataset == 'forecast_inputs' else None))
        if dataset == 'image_manifests':
            conn.execute('UPDATE image_records SET bronze_commit_id=%s WHERE lane=%s AND image_id=%s',
                         (manifest['commit_id'], manifest['lane'], row['image_id']))
        elif dataset == 'counts':
            conn.execute('UPDATE image_count_records SET silver_commit_id=%s WHERE lane=%s AND event_id=%s',
                         (manifest['commit_id'], manifest['lane'], row['event_id']))


def forget(conn, dataset, lane, rows):
    """Immutable source receipts can leave PG with their retired hot rows; snapshots remain durable."""
    if not rows:
        return
    conn.execute("DELETE FROM lake_receipts WHERE dataset=%s AND lane=%s "
                 "AND source_key IN (SELECT jsonb_array_elements(%s::jsonb))",
                 (dataset, lane, Jsonb([source_key(dataset, row) for row in rows])))
