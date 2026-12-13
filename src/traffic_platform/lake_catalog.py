"""Small PostgreSQL catalog. Snapshot membership is delta-based, independent of camera count."""

import json

from psycopg.types.json import Jsonb

from . import lake_receipts

SCHEMA = """
CREATE TABLE IF NOT EXISTS lake_sources (
 source_id text PRIMARY KEY, uri text NOT NULL, kind text NOT NULL, metadata jsonb NOT NULL,
 registered_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS lake_datasets (
 name text PRIMARY KEY, layer text NOT NULL, schema_version integer NOT NULL,
 definition jsonb NOT NULL
);
CREATE TABLE IF NOT EXISTS lake_commits (
 commit_id text PRIMARY KEY, dataset text NOT NULL REFERENCES lake_datasets(name),
 lane text NOT NULL, bucket_uri text NOT NULL, parent_id text REFERENCES lake_commits(commit_id),
 manifest_key text NOT NULL, manifest_sha256 text NOT NULL, manifest jsonb NOT NULL,
 receipts jsonb NOT NULL DEFAULT '[]',
 state text NOT NULL CHECK(state IN ('PENDING','COMMITTED')),
 created_at timestamptz NOT NULL DEFAULT now(), committed_at timestamptz
);
CREATE INDEX IF NOT EXISTS lake_latest ON lake_commits(bucket_uri,dataset,lane,committed_at DESC)
 WHERE state='COMMITTED';
CREATE TABLE IF NOT EXISTS lake_objects (
 object_id text PRIMARY KEY, bucket_uri text NOT NULL, object_key text NOT NULL,
 sha256 text NOT NULL, bytes bigint NOT NULL, rows bigint NOT NULL,
 metadata jsonb NOT NULL, verified_at timestamptz,
 UNIQUE(bucket_uri,object_key)
);
CREATE TABLE IF NOT EXISTS lake_commit_objects (
 commit_id text NOT NULL REFERENCES lake_commits(commit_id),
 object_id text NOT NULL REFERENCES lake_objects(object_id),
 action text NOT NULL CHECK(action IN ('ADD','REMOVE')),
 PRIMARY KEY(commit_id,object_id)
);
CREATE TABLE IF NOT EXISTS lake_local_inputs (
 local_path text PRIMARY KEY, object_id text NOT NULL REFERENCES lake_objects(object_id),
 registered_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS lake_jobs (
 job_id bigserial PRIMARY KEY, lane text NOT NULL, started_at timestamptz NOT NULL DEFAULT now(),
 finished_at timestamptz, state text NOT NULL, summary jsonb NOT NULL DEFAULT '{}'
);
CREATE TABLE IF NOT EXISTS lake_sealed_minutes (
 lane text NOT NULL, camera_id text NOT NULL, detector_id text NOT NULL, minute_end bigint NOT NULL,
 observations bigint NOT NULL, feature_commit_id text NOT NULL,
 sealed_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(lane,camera_id,detector_id,minute_end)
);
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS lake_commit_id text;
ALTER TABLE count_events ADD COLUMN IF NOT EXISTS lake_commit_id text;
ALTER TABLE minute_features ADD COLUMN IF NOT EXISTS lake_commit_id text;
ALTER TABLE forecasts ADD COLUMN IF NOT EXISTS lake_commit_id text;
ALTER TABLE forecasts ADD COLUMN IF NOT EXISTS lake_input_commit_id text;
ALTER TABLE forecasts ADD COLUMN IF NOT EXISTS lake_input_object_id text;
CREATE INDEX IF NOT EXISTS lake_counts_pending ON count_events(lane,created_at) WHERE lake_commit_id IS NULL;
CREATE INDEX IF NOT EXISTS lake_minutes_pending ON minute_features(lane,minute_end) WHERE lake_commit_id IS NULL;
CREATE INDEX IF NOT EXISTS lake_forecasts_pending ON forecasts(lane,origin) WHERE lake_commit_id IS NULL;
CREATE INDEX IF NOT EXISTS lake_images_pending ON outbox(lane,created_at)
 WHERE lake_commit_id IS NULL AND topic LIKE '%.images.v1';
INSERT INTO platform_schema VALUES(2) ON CONFLICT DO NOTHING;
""" + lake_receipts.SCHEMA

KEYS = {
    'counts': ['lane', 'event_id'],
    'minute_features': ['lane', 'camera_id', 'detector_id', 'minute_end'],
    'minute_series_v1': ['lane', 'camera_id', 'detector_id', 'minute_end'],
    'forecasts': ['deployment_id', 'origin'],
    'image_manifests': ['lane', 'image_id'],
}


def latest(conn, bucket, dataset, lane):
    return conn.execute("SELECT c.* FROM lake_commits c WHERE bucket_uri=%s AND dataset=%s AND lane=%s "
                        "AND state='COMMITTED' AND NOT EXISTS(SELECT 1 FROM lake_commits child "
                        "WHERE child.parent_id=c.commit_id AND child.state='COMMITTED') "
                        "ORDER BY committed_at DESC,commit_id DESC LIMIT 1",
                        (bucket, dataset, lane)).fetchone()


def files(conn, commit_id):
    return conn.execute("""WITH RECURSIVE chain AS (
      SELECT commit_id,parent_id,0 AS depth FROM lake_commits WHERE commit_id=%s AND state='COMMITTED'
      UNION ALL SELECT p.commit_id,p.parent_id,c.depth+1 FROM lake_commits p JOIN chain c ON p.commit_id=c.parent_id
    ), membership AS (
      SELECT f.object_id,f.action,row_number() OVER(PARTITION BY f.object_id ORDER BY c.depth) AS rank
      FROM chain c JOIN lake_commit_objects f USING(commit_id)
    ) SELECT o.* FROM membership m JOIN lake_objects o USING(object_id)
      WHERE m.rank=1 AND m.action='ADD' ORDER BY o.object_key""", (commit_id,)).fetchall()


def record_pending(conn, manifest, manifest_key, checksum, receipts):
    definition = manifest['definition']
    conn.execute("INSERT INTO lake_datasets(name,layer,schema_version,definition) VALUES(%s,%s,%s,%s) "
                 "ON CONFLICT(name) DO NOTHING",
                 (manifest['dataset'], definition['layer'], 1, Jsonb(definition)))
    previous = conn.execute("SELECT definition FROM lake_datasets WHERE name=%s",
                            (manifest['dataset'],)).fetchone()['definition']
    if previous != definition:
        raise ValueError('LAKE_SCHEMA_CONTRACT_CHANGED_REQUIRES_NEW_DATASET_VERSION')
    conn.execute("INSERT INTO lake_commits(commit_id,dataset,lane,bucket_uri,parent_id,manifest_key,"
                 "manifest_sha256,manifest,receipts,state) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,'PENDING') "
                 "ON CONFLICT DO NOTHING",
                 (manifest['commit_id'], manifest['dataset'], manifest['lane'], manifest['bucket_uri'],
                  manifest['parent_id'], manifest_key, checksum, Jsonb(manifest), Jsonb(json_safe(receipts))))
    for obj in manifest['add']:
        conn.execute("INSERT INTO lake_objects(object_id,bucket_uri,object_key,sha256,bytes,rows,metadata) "
                     "VALUES(%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                     (obj['object_id'], manifest['bucket_uri'], obj['key'], obj['sha256'], obj['bytes'],
                      obj['rows'], Jsonb(obj['metadata'])))
        conn.execute("INSERT INTO lake_commit_objects VALUES(%s,%s,'ADD') ON CONFLICT DO NOTHING",
                     (manifest['commit_id'], obj['object_id']))
    for object_id in manifest['remove']:
        conn.execute("INSERT INTO lake_commit_objects VALUES(%s,%s,'REMOVE') ON CONFLICT DO NOTHING",
                     (manifest['commit_id'], object_id))


def acknowledge(conn, manifest, records):
    """Receipts are for exact source identities/revisions, never an entire dirty table."""
    lake_receipts.acknowledge(conn, manifest, records)
    dataset, commit_id = manifest['dataset'], manifest['commit_id']
    for row in records:
        if dataset == 'counts':
            conn.execute("UPDATE count_events SET lake_commit_id=%s WHERE lane=%s AND event_id=%s",
                         (commit_id, row['lane'], row['event_id']))
        elif dataset == 'minute_features':
            conn.execute("UPDATE minute_features SET lake_commit_id=%s WHERE lane=%s AND camera_id=%s "
                         "AND detector_id=%s AND minute_end=%s AND revision=%s",
                         (commit_id, row['lane'], row['camera_id'], row['detector_id'],
                          row['minute_end'], row['revision']))
        elif dataset in ('forecasts', 'forecast_inputs'):
            field = 'lake_input_commit_id' if dataset == 'forecast_inputs' else 'lake_commit_id'
            conn.execute(f"UPDATE forecasts SET {field}=%s WHERE deployment_id=%s AND origin=%s",
                         (commit_id, row['deployment_id'], row['origin']))
            if dataset == 'forecast_inputs':
                conn.execute("UPDATE forecasts SET lake_input_object_id=%s WHERE deployment_id=%s AND origin=%s",
                             (row['input_object_id'], row['deployment_id'], row['origin']))
                conn.execute('INSERT INTO lake_local_inputs(local_path,object_id) VALUES(%s,%s) '
                             'ON CONFLICT(local_path) DO NOTHING', (row['input_path'], row['input_object_id']))
        elif dataset == 'image_manifests' and row.get('delivery_id'):
            conn.execute("UPDATE outbox SET lake_commit_id=%s WHERE lane=%s AND event_id=%s",
                         (commit_id, row['lane'], row['delivery_id']))


def summary(conn, bucket):
    datasets = conn.execute("SELECT dataset,lane,count(*) AS commits,max(committed_at) AS last_commit "
                            "FROM lake_commits WHERE bucket_uri=%s AND state='COMMITTED' "
                            "GROUP BY dataset,lane ORDER BY dataset,lane", (bucket,)).fetchall()
    return {'datasets': datasets, 'objects': conn.execute(
        "SELECT count(*) AS n FROM lake_objects WHERE bucket_uri=%s AND verified_at IS NOT NULL",
        (bucket,)).fetchone()['n'], 'pending_commits': conn.execute(
        "SELECT count(*) AS n FROM lake_commits WHERE bucket_uri=%s AND state='PENDING'",
        (bucket,)).fetchone()['n']}


def json_safe(value):
    return json.loads(json.dumps(value, default=lambda x: x.isoformat()))
