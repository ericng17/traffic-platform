import json
import shutil
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path

import pytest

from traffic_platform import lake_catalog as catalog
from traffic_platform.contracts import CountEvent, ImageEvent, digest
from traffic_platform.lake_retention import retire
from traffic_platform.lake_service import Lake
from traffic_platform.lake_storage import ObjectStore
from traffic_platform.settings import Settings
from traffic_platform.lake_checkpoint import backup, restore
from traffic_platform.lake import save_input
from psycopg.types.json import Jsonb
import numpy as np


def settings_for(store, root):
    return Settings(database_url=store.database_url, lake_dir=str(root / 'cache'),
                    lake_bucket_uri='file://' + str(root / 'remote'))


def add_counts(store, nodes=28, revision=2, tick=1800000000):
    events = []
    for node in range(nodes):
        camera = f'camera-{node}'
        for index in range(revision):
            image = f'{camera}-{index}-{tick}'
            events.append(CountEvent(event_id=digest([image, 'd']), image_id=image, camera_id=camera,
                                     detector_id='d', captured_at=datetime.fromtimestamp(tick + index * 20,
                                                                                       timezone.utc),
                                     status='ok', counts=[index + 1, 0, 2, 0]).model_dump(mode='json'))
    store.ingest_counts('live', events)
    for node in range(nodes):
        store.save_minutes('live', [dict(camera_id=f'camera-{node}', detector_id='d', minute_end=tick + 60,
                                        revision=revision, two_wheel=(revision + 1) / 2, bus=0, car=2, truck=0,
                                        valid_images=revision, error_images=0, span_seconds=(revision - 1) * 20,
                                        eligible=revision > 1)])
    return events


def test_object_store_is_immutable_and_verified(tmp_path):
    source = tmp_path / 'object'
    source.write_bytes(b'valid')
    from traffic_platform.sources import sha256_file
    remote = ObjectStore('file://' + str(tmp_path / 'remote'))
    checksum = sha256_file(source)
    remote.put_verified('data/object', source, checksum)
    remote.put_verified('data/object', source, checksum)
    (tmp_path / 'remote/data/object').write_bytes(b'corrupt')
    with pytest.raises(ValueError, match='COLLISION'):
        remote.put_verified('data/object', source, checksum)
    with pytest.raises(ValueError, match='UNSAFE'):
        remote.put_verified('../object', source, checksum)


def test_lake_console_entrypoint_has_success_exit_code(monkeypatch):
    import sys
    from traffic_platform import cli, lake_cli
    monkeypatch.setattr(sys, 'argv', ['traffic-platform', 'lake-status'])
    monkeypatch.setattr(cli.Store, 'ensure_schema', lambda self: None)
    monkeypatch.setattr(cli.Store, 'migrate', lambda _: pytest.fail('recurring lake jobs must not migrate'))
    monkeypatch.setattr(lake_cli, 'dispatch', lambda *args: {'objects': 0})
    # Installed console scripts call sys.exit(main()); returning a dict means exit code 1.
    assert cli.main() is None


@pytest.mark.integration
def test_gold_inputs_retention_and_full_catalog_checkpoint(integration_store, tmp_path):
    store = integration_store
    settings = settings_for(store, tmp_path)
    add_counts(store, 1)
    paths = []
    for origin in (1800000060, 1800000120):
        path = save_input(Path(settings.lake_dir), 'deployment', origin, str(origin),
                          np.ones((1, 4, 12, 144), dtype=np.float32))
        paths.append(path)
        with store.connect() as conn:
            conn.execute("INSERT INTO forecasts(deployment_id,lane,origin,model_id,graph_id,detector_id,"
                         "input_sha256,result,issued_at) VALUES('deployment','live',%s,'m','g','d','tensor',%s,"
                         "now()-interval '4 days')", (origin, Jsonb({'input_archive': str(path)})))
    with store.connect() as conn:
        conn.execute("INSERT INTO lake_sources VALUES('raw','hf://buckets/owner/raw','bucket','{}',now())")
    lake = Lake(store, settings)
    lake.cycle()
    results = lake.read('forecasts')
    assert len(results) == 2
    assert all(json.loads(r['result'])['lake_input_object_id'] for r in results)
    assert all(o['metadata']['shape'][-1] == 144 for o in lake.select_files('forecast_inputs'))
    with store.connect() as conn:
        conn.execute("UPDATE lake_local_inputs SET registered_at=now()-interval '4 days'")
    removed = retire(store, settings, apply=True)
    assert removed['forecast_rows'] == 1 and removed['input_files'] == 1
    assert not paths[0].exists() and paths[1].exists()
    checkpoint = backup(lake)
    with store.connect() as conn:
        conn.execute('TRUNCATE lake_history_parts,lake_history_runs,lake_image_index,lake_image_inventory_parts,lake_image_inventories,'
                     'lake_receipts,lake_commit_objects,lake_commits,lake_objects,lake_datasets,'
                     'lake_local_inputs,lake_sources')
    restored = restore(lake, checkpoint['sha256'])
    assert restored['sources'] == 1 and len(restored['datasets']) == 5
    assert len(lake.read('forecasts')) == 2


@pytest.mark.integration
def test_manifest_failure_keeps_sources_pending_and_retries(integration_store, tmp_path):
    store = integration_store
    add_counts(store, 1)
    settings = settings_for(store, tmp_path)

    class ManifestOffline(ObjectStore):
        def put_verified(self, key, *args):
            if key.startswith('manifests/'):
                raise ConnectionError('manifest unavailable')
            return super().put_verified(key, *args)

    with pytest.raises(ConnectionError):
        Lake(store, settings, ManifestOffline(settings.lake_bucket_uri)).cycle()
    assert Lake(store, settings).select_files('counts') == []
    Lake(store, settings).cycle()
    assert len(Lake(store, settings).read('counts')) == 2


@pytest.mark.integration
@pytest.mark.parametrize('nodes', [28, 144])
def test_snapshots_scale_and_retry_without_duplicates(integration_store, tmp_path, nodes):
    store = integration_store
    events = add_counts(store, nodes)
    settings = settings_for(store, tmp_path)
    lake = Lake(store, settings)
    report = lake.cycle()
    assert report['rows'] == nodes * 4
    assert len(lake.read('counts')) == nodes * 2
    assert len(lake.read('minute_features')) == nodes
    assert len(lake.read('minute_series_v1')) == nodes
    assert lake.cycle()['rows'] == 0
    store.ingest_counts('live', events)
    assert lake.cycle()['rows'] == 0
    source = lake.select_files('counts')[0]
    with store.connect() as conn:
        assert conn.execute("SELECT count(*) AS n FROM lake_objects WHERE verified_at IS NOT NULL").fetchone()['n'] == 3
        assert conn.execute('SELECT count(*) AS n FROM count_events WHERE lake_commit_id IS NULL').fetchone()['n'] == 0
    (Path(settings.lake_dir) / '_managed/staging' / (source['sha256'] + '.parquet')).unlink()
    assert len(lake.read('counts', cameras=['camera-0'])) == 2


@pytest.mark.integration
def test_failed_upload_not_visible_and_recovers_after_cache_loss(integration_store, tmp_path):
    store = integration_store
    add_counts(store, 2)
    settings = settings_for(store, tmp_path)

    class Offline(ObjectStore):
        def put_verified(self, *args):
            raise ConnectionError('fixture outage')

    with pytest.raises(ConnectionError):
        Lake(store, settings, Offline(settings.lake_bucket_uri)).cycle()
    with store.connect() as conn:
        assert conn.execute("SELECT count(*) AS n FROM lake_commits WHERE state='PENDING'").fetchone()['n'] == 1
        assert conn.execute('SELECT count(*) AS n FROM count_events WHERE lake_commit_id IS NOT NULL').fetchone()['n'] == 0
    lake = Lake(store, settings)
    assert lake.select_files('counts') == []
    shutil.rmtree(lake.stage)
    lake.stage.mkdir()
    lake.cycle()
    assert len(lake.read('counts')) == 4
    with store.connect() as conn:
        assert conn.execute("SELECT count(*) AS n FROM lake_commits WHERE state='PENDING'").fetchone()['n'] == 0


@pytest.mark.integration
def test_remote_corruption_never_acknowledges(integration_store, tmp_path):
    store = integration_store
    add_counts(store, 1)
    settings = settings_for(store, tmp_path)

    class Corrupt(ObjectStore):
        def download(self, key, target):
            result = super().download(key, target)
            Path(target).write_bytes(b'corrupt')
            return result

    with pytest.raises(ValueError, match='CHECKSUM'):
        Lake(store, settings, Corrupt(settings.lake_bucket_uri)).cycle()
    with store.connect() as conn:
        assert conn.execute("SELECT count(*) AS n FROM lake_commits WHERE state='COMMITTED'").fetchone()['n'] == 0
        assert conn.execute('SELECT count(*) AS n FROM count_events WHERE lake_commit_id IS NOT NULL').fetchone()['n'] == 0


@pytest.mark.integration
def test_late_revisions_compaction_and_remote_catalog_restore(integration_store, tmp_path):
    store = integration_store
    add_counts(store, 2)
    settings = settings_for(store, tmp_path)
    lake = Lake(store, settings)
    lake.cycle()
    with store.connect() as conn:
        old = catalog.latest(conn, settings.lake_bucket_uri, 'minute_features', 'live')['commit_id']
    add_counts(store, 2, revision=3)
    lake.cycle()
    assert all(row['revision'] == 2 for row in lake.read('minute_features', old))
    assert all(row['revision'] == 3 for row in lake.read('minute_features'))
    result = lake.compact('minute_features')
    assert result['rows'] == 2
    latest = result['commit_id']
    expected = lake.read('minute_features', latest)
    with store.connect() as conn:
        conn.execute('TRUNCATE lake_history_parts,lake_history_runs,lake_image_index,lake_image_inventory_parts,lake_image_inventories,'
                     'lake_receipts,lake_commit_objects,lake_commits,lake_objects,lake_datasets,lake_local_inputs')
    restored = lake.restore('minute_features', latest)
    assert restored['restored_commits'] == 3
    assert lake.read('minute_features') == expected
    assert len(lake.select_files('minute_features')) == 1


@pytest.mark.integration
def test_retention_requires_remote_receipts_and_seals_bucket(integration_store, tmp_path):
    store = integration_store
    events = add_counts(store, 1)
    settings = settings_for(store, tmp_path)
    with store.connect() as conn:
        conn.execute("UPDATE count_events SET created_at=now()-interval '4 days'")
    assert retire(store, settings, apply=True)['raw_rows'] == 0
    Lake(store, settings).cycle()
    with store.connect() as conn:
        conn.execute("INSERT INTO dirty_minutes VALUES('live','camera-0','d',1800000060,3)")
    assert retire(store, settings, apply=True)['raw_rows'] == 0
    with store.connect() as conn:
        conn.execute('DELETE FROM dirty_minutes')
        conn.execute('UPDATE count_events SET created_at=now()')
    assert retire(store, settings, apply=True)['raw_rows'] == 0
    with store.connect() as conn:
        conn.execute("UPDATE count_events SET created_at=now()-interval '4 days'")
    planned = retire(store, settings)
    assert planned['raw_rows'] == 2
    with store.connect() as conn:
        assert conn.execute('SELECT count(*) AS n FROM count_events').fetchone()['n'] == 2
    assert retire(store, settings, apply=True)['raw_rows'] == 2
    assert len(Lake(store, settings).read('counts')) == 2
    store.ingest_counts('live', events)
    with store.connect() as conn:
        assert conn.execute('SELECT count(*) AS n FROM count_events').fetchone()['n'] == 0
        assert conn.execute("SELECT count(*) AS n FROM dead_letters WHERE stage='RETIRED_MINUTE'").fetchone()['n'] == 2
    image = ImageEvent(image_id='i', camera_id='camera-0', captured_at='2027-01-15T08:00:05Z',
                       image_uri='/image.jpg')
    # Use the exact retired bucket; timestamps here come from the fixture epoch.
    image = image.model_copy(update={'captured_at': datetime.fromtimestamp(1800000005, timezone.utc)})
    with pytest.raises(ValueError, match='RETIRED'):
        store.publish_image(settings, image)


@pytest.mark.integration
def test_bronze_manifest_and_lane_isolation(integration_store, tmp_path):
    store = integration_store
    settings = settings_for(store, tmp_path)
    image = ImageEvent(image_id='i', camera_id='any-node-id', captured_at='2026-12-06T01:00:00Z',
                       image_uri='hf://buckets/owner/images/immutable.jpg', image_sha256='a' * 64)
    store.publish_image(settings, image)
    lake = Lake(store, settings)
    lake.cycle()
    assert lake.read('image_manifests')[0]['camera_id'] == 'any-node-id'
    assert Lake(store, replace(settings, lane='backfill')).select_files('image_manifests') == []
    manifest = tmp_path / 'images.jsonl'
    manifest.write_text(json.dumps(image.model_dump(mode='json')) + '\n')
    from traffic_platform.sources import sha256_file
    lake.import_manifest(str(manifest), sha256_file(manifest))
    assert len(lake.read('image_manifests')) == 1
    with store.connect() as conn:
        assert conn.execute('SELECT lake_commit_id FROM outbox').fetchone()['lake_commit_id']
