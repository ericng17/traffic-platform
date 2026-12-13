"""Run in the lake container: verify remote bytes, restore into a disposable DB, compare logical data."""

import json
import tempfile
import time
import urllib.request
from dataclasses import replace
from pathlib import Path

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from traffic_platform import lake_catalog as catalog
from traffic_platform.contracts import digest
from traffic_platform.lake_checkpoint import backup, restore
from traffic_platform.lake_service import Lake
from traffic_platform.settings import Settings
from traffic_platform.store import Store


def logical_hash(rows):
    return digest(sorted(catalog.json_safe(rows), key=lambda row: json.dumps(row, sort_keys=True)))


def verify():
    settings = Settings.env()
    source = Store(settings.database_url)
    lake = Lake(source, settings)
    minute_shadow = lake.verify_minutes()
    checkpoint = backup(lake)
    datasets = ['image_manifests', 'counts', 'minute_features', 'minute_series_v1', 'forecasts']
    expected = {name: lake.read(name) for name in datasets}
    assert expected['counts'] and expected['forecasts'], 'Need an actual populated deployment to verify'
    with source.connect() as conn:
        identities = conn.execute('SELECT event_id FROM count_events WHERE lane=%s', (settings.lane,)).fetchall()
        assert {r['event_id'] for r in identities} <= {r['event_id'] for r in expected['counts']}
        assert catalog.summary(conn, settings.lake_bucket_uri)['pending_commits'] == 0
    dbname = 'traffic_lake_verify_' + str(int(time.time()))
    connection = conninfo_to_dict(settings.database_url)
    created = False
    try:
        with psycopg.connect(settings.database_url, autocommit=True) as conn:
            conn.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(dbname)))
            created = True
        with tempfile.TemporaryDirectory(prefix='lake-recovery-') as directory:
            connection['dbname'] = dbname
            recovery_settings = replace(settings, database_url=make_conninfo(**connection), lake_dir=directory)
            recovery_store = Store(recovery_settings.database_url)
            recovery_store.migrate()
            recovery = Lake(recovery_store, recovery_settings)
            restored = restore(recovery, checkpoint['sha256'])
            actual = {name: recovery.read(name) for name in datasets}
            assert {name: logical_hash(rows) for name, rows in actual.items()} == {
                name: logical_hash(rows) for name, rows in expected.items()}
            assert recovery.select_files('forecast_inputs'), 'Forecast tensors must also survive recovery'
            with recovery_store.connect() as conn:
                object_count = conn.execute('SELECT count(*) AS n FROM lake_objects').fetchone()['n']
        headers = {'Authorization': 'Bearer ' + settings.api_token}
        for route in ['/health/ready', '/lake/datasets', '/lake/jobs', '/forecasts/latest']:
            request = urllib.request.Request('http://api:8000' + route, headers=headers)
            with urllib.request.urlopen(request, timeout=15) as response:
                assert response.status == 200
        result = {'passed': True, 'verified_at': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
                  'bucket_uri': lake.backend.uri, 'lane': settings.lane, 'catalog_checkpoint': checkpoint,
                  'rows': {name: len(rows) for name, rows in expected.items()},
                  'camera_count': len({r['camera_id'] for r in expected['counts']}),
                  'remote_objects_downloaded_and_verified': object_count,
                  'restored_datasets': len(restored['datasets']), 'api_checked': True,
                  'minute_series_shadow': minute_shadow,
                  'recovery_database_disposable': True}
        output = Path('/data/validation/lake.json')
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(result, indent=2) + '\n')
        print(json.dumps(result), flush=True)
    finally:
        if created:
            with psycopg.connect(settings.database_url, autocommit=True) as conn:
                conn.execute(sql.SQL('DROP DATABASE {}').format(sql.Identifier(dbname)))


if __name__ == '__main__':
    verify()
