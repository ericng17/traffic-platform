import shutil
import json
from dataclasses import replace
from datetime import datetime, timezone

import pytest

from traffic_platform import lake_catalog as catalog
from traffic_platform import lake_receipts as receipts
from traffic_platform.contracts import CountEvent, digest
from traffic_platform.lake_checkpoint import backup, restore
from traffic_platform.lake_retention import retire
from traffic_platform.lake_service import DEFINITIONS, Lake
from traffic_platform.lake_storage import ObjectStore
from traffic_platform.settings import Settings

from test_lake import add_counts, settings_for


def age_counts(store):
    with store.connect() as conn:
        conn.execute("UPDATE count_events SET created_at=now()-interval '4 days'")


def head(lake, dataset):
    with lake.store.connect() as conn:
        return catalog.latest(conn, lake.backend.uri, dataset, lake.settings.lane)['commit_id']


def test_gold_definition_preserves_legacy_contract_and_reader_default(monkeypatch):
    assert DEFINITIONS['minute_features']['layer'] == 'silver'
    assert 'missing' not in DEFINITIONS['minute_features']['schema']
    assert DEFINITIONS['minute_series_v1']['layer'] == 'gold'
    assert DEFINITIONS['minute_series_v1']['aggregation']['window_seconds'] == 60
    assert Settings().lake_minute_dataset == 'minute_features'
    monkeypatch.setenv('LAKE_MINUTE_DATASET', 'invalid')
    with pytest.raises(ValueError, match='LAKE_MINUTE_DATASET'):
        Settings.env()


def test_destination_migration_preserves_legacy_snapshot_bytes_and_retries(integration_store, tmp_path):
    from traffic_platform.lake_migration import copy_legacy
    store = integration_store
    add_counts(store, 2)
    source = Lake(store, settings_for(store, tmp_path))
    source.cycle(datasets=('counts', 'minute_features'))
    target = Lake(store, replace(source.settings, lake_bucket_uri='file://' + str(tmp_path / 'new-remote')))
    result = copy_legacy(target, source.backend.uri)
    assert copy_legacy(target, source.backend.uri) == result
    assert target.read('counts') == source.read('counts')
    assert target.read('minute_features') == source.read('minute_features')
    assert target.select_files('counts')[0]['sha256'] == source.select_files('counts')[0]['sha256']
    target.cycle()
    assert target.verify_minutes()['passed']


@pytest.mark.integration
def test_legacy_receipts_shadow_readback_and_reader_rollback(integration_store, tmp_path):
    store = integration_store
    add_counts(store, 2)
    lake = Lake(store, settings_for(store, tmp_path))
    lake.cycle(datasets=('counts', 'minute_features'))
    old_head = head(lake, 'minute_features')
    old_definition = DEFINITIONS['minute_features'].copy()
    # Simulate a legacy deployment: source-row flags exist, scoped receipts do not.
    with store.connect() as conn:
        conn.execute('DELETE FROM lake_receipts')
        assert conn.execute('SELECT lake_commit_id FROM minute_features LIMIT 1').fetchone()['lake_commit_id']
    with pytest.raises(ValueError, match='BOTH_MINUTE_DATASET_HEADS'):
        lake.verify_minutes()
    lake.cycle()
    assert head(lake, 'minute_features') == old_head
    assert DEFINITIONS['minute_features'] == old_definition
    gold = lake.read('minute_series_v1')
    assert len(gold) == 2 and all(row['revision'] == 2 and not row['missing'] for row in gold)
    assert all('archived' not in row for row in gold)
    assert lake.verify_minutes()['rows'] == 2
    assert lake.cycle()['rows'] == 0
    assert 'missing' not in lake.read_minutes()[0]
    switched = Lake(store, replace(lake.settings, lake_minute_dataset='minute_series_v1'))
    assert switched.read_minutes() == gold
    assert Lake(store, lake.settings).read_minutes() == lake.read('minute_features', old_head)


@pytest.mark.integration
def test_gold_manifest_outage_preserves_raw_and_retries(integration_store, tmp_path):
    store = integration_store
    add_counts(store, 1)
    age_counts(store)
    settings = settings_for(store, tmp_path)

    class OfflineGold(ObjectStore):
        def put_verified(self, key, *args):
            if key.startswith('manifests/minute_series_v1/'):
                raise ConnectionError('gold manifest unavailable')
            return super().put_verified(key, *args)

    with pytest.raises(ConnectionError):
        Lake(store, settings, OfflineGold(settings.lake_bucket_uri)).cycle()
    lake = Lake(store, settings)
    assert lake.read('minute_features') and lake.read('minute_series_v1') == []
    assert retire(store, settings, apply=True)['raw_rows'] == 0
    with store.connect() as conn:
        assert conn.execute("SELECT count(*) AS n FROM lake_receipts WHERE dataset='minute_series_v1'").fetchone()['n'] == 0
    shutil.rmtree(lake.stage)
    lake.stage.mkdir()
    lake.cycle()
    assert lake.verify_minutes()['passed']
    assert retire(store, settings, apply=True)['raw_rows'] == 2
    with store.connect() as conn:
        seal = conn.execute('SELECT feature_commit_id FROM lake_sealed_minutes').fetchone()
        assert conn.execute("SELECT count(*) AS n FROM lake_receipts WHERE dataset='counts'").fetchone()['n'] == 0
        assert conn.execute("SELECT count(*) AS n FROM lake_receipts WHERE dataset='minute_series_v1'").fetchone()['n'] == 1
    assert seal['feature_commit_id'] == head(lake, 'minute_series_v1')


@pytest.mark.integration
def test_correction_during_gold_upload_keeps_new_revision_pending(integration_store, tmp_path):
    store = integration_store
    add_counts(store, 1)
    settings = replace(settings_for(store, tmp_path), lake_max_batches=1)

    class CorrectDuringUpload(ObjectStore):
        corrected = False

        def put_verified(self, key, *args):
            if key.startswith('gold/minute_series_v1/') and not self.corrected:
                self.corrected = True
                add_counts(store, 1, revision=3)
                age_counts(store)
            return super().put_verified(key, *args)

    Lake(store, settings, CorrectDuringUpload(settings.lake_bucket_uri)).cycle()
    lake = Lake(store, settings)
    old_gold = head(lake, 'minute_series_v1')
    assert lake.read('minute_series_v1')[0]['revision'] == 2
    with store.connect() as conn:
        current = conn.execute('SELECT * FROM minute_features').fetchone()
        assert current['revision'] == 3
        assert receipts.get(conn, settings.lake_bucket_uri, 'minute_series_v1', 'live', current) is None
    with pytest.raises(ValueError, match='UNPUBLISHED_OR_DIRTY'):
        lake.verify_minutes()
    assert retire(store, settings, apply=True)['raw_rows'] == 0
    lake.cycle()
    assert lake.read('minute_series_v1', old_gold)[0]['revision'] == 2
    assert lake.read('minute_series_v1')[0]['revision'] == 3
    assert lake.verify_minutes()['passed']
    assert lake.cycle()['rows'] == 0


@pytest.mark.integration
def test_receipts_are_independent_by_destination_and_lane(integration_store, tmp_path):
    store = integration_store
    add_counts(store, 1)
    age_counts(store)
    a = Lake(store, settings_for(store, tmp_path / 'a'))
    b = Lake(store, settings_for(store, tmp_path / 'b'))
    a.cycle()
    b.cycle(datasets=('counts', 'minute_features'))
    assert retire(store, b.settings, apply=True)['raw_rows'] == 0
    assert not Lake(store, replace(a.settings, lane='backfill')).read('minute_series_v1')
    b.cycle()
    assert b.verify_minutes()['passed']
    with store.connect() as conn:
        assert conn.execute("SELECT count(*) AS n FROM lake_receipts WHERE dataset='minute_series_v1'").fetchone()['n'] == 2
    assert retire(store, b.settings, apply=True)['raw_rows'] == 2


@pytest.mark.integration
@pytest.mark.parametrize('tamper', ['wrong_commit_dataset', 'wrong_destination', 'wrong_revision'])
def test_retention_rejects_mismatched_receipts(integration_store, tmp_path, tamper):
    store = integration_store
    add_counts(store, 1)
    age_counts(store)
    lake = Lake(store, settings_for(store, tmp_path))
    lake.cycle()
    with store.connect() as conn:
        if tamper == 'wrong_commit_dataset':
            conn.execute("UPDATE lake_receipts SET commit_id=%s WHERE dataset='minute_series_v1'",
                         (head(lake, 'minute_features'),))
        elif tamper == 'wrong_destination':
            conn.execute("UPDATE lake_receipts SET bucket_uri='file:///different' WHERE dataset='counts'")
        else:
            conn.execute("UPDATE lake_receipts SET revision=99 WHERE dataset='minute_series_v1'")
    assert retire(store, lake.settings, apply=True)['raw_rows'] == 0
    with store.connect() as conn:
        assert conn.execute('SELECT count(*) AS n FROM count_events').fetchone()['n'] == 2


@pytest.mark.integration
def test_backfill_from_cold_snapshot_and_restore_old_new_catalogs(integration_store, tmp_path):
    store = integration_store
    add_counts(store, 2)
    lake = Lake(store, settings_for(store, tmp_path))
    lake.cycle(datasets=('counts', 'minute_features'))
    legacy_head = head(lake, 'minute_features')
    legacy_backup = backup(lake)
    expected = lake.read('minute_features')
    with store.connect() as conn:
        conn.execute('DELETE FROM minute_features')
        conn.execute('DELETE FROM count_events')
    shutil.rmtree(lake.stage)
    lake.stage.mkdir()
    assert lake.backfill_minutes(legacy_head)['rows'] == 2
    gold_head = head(lake, 'minute_series_v1')
    lake.backfill_minutes(legacy_head)
    assert head(lake, 'minute_series_v1') == gold_head
    assert lake.verify_minutes()['passed']
    both_backup = backup(lake)
    with store.connect() as conn:
        conn.execute('TRUNCATE lake_history_parts,lake_history_runs,lake_image_index,lake_image_inventory_parts,lake_image_inventories,'
                     'lake_receipts,lake_commit_objects,lake_commits,lake_objects,lake_datasets,lake_local_inputs')
    shutil.rmtree(lake.stage)
    lake.stage.mkdir()
    restore(lake, legacy_backup['sha256'])
    assert lake.read('minute_features') == expected
    assert lake.read('minute_series_v1') == []
    restore(lake, both_backup['sha256'])
    assert lake.read('minute_features') == expected
    assert len(lake.read('minute_series_v1')) == 2
    with store.connect() as conn:
        # Recovering historical catalogs must not fabricate operational upload receipts.
        assert conn.execute('SELECT count(*) AS n FROM lake_receipts').fetchone()['n'] == 0


@pytest.mark.integration
def test_gold_keeps_missing_distinct_from_zero(integration_store, tmp_path):
    store = integration_store
    for camera, status in [('missing', 'error'), ('zero', 'ok')]:
        event = CountEvent(event_id=digest([camera, 'd']), image_id=camera, camera_id=camera,
                           detector_id='d', captured_at=datetime.fromtimestamp(1800000005, timezone.utc),
                           status=status, counts=None if status == 'error' else [0, 0, 0, 0],
                           error='bad image' if status == 'error' else None)
        store.ingest_counts('live', [event.model_dump(mode='json')])
        store.save_minutes('live', [dict(camera_id=camera, detector_id='d', minute_end=1800000060,
            revision=1, two_wheel=0, bus=0, car=0, truck=0, valid_images=int(status == 'ok'),
            error_images=int(status == 'error'), span_seconds=0., eligible=False)])
    lake = Lake(store, settings_for(store, tmp_path))
    lake.cycle()
    rows = {r['camera_id']: r for r in lake.read('minute_series_v1')}
    assert rows['missing']['counts'] is None and rows['missing']['missing'] is True
    assert rows['zero']['counts'] == [0., 0., 0., 0.] and rows['zero']['missing'] is False
    assert lake.verify_minutes()['passed']


@pytest.mark.integration
def test_gold_compaction_and_equal_revision_conflict(integration_store, tmp_path):
    store = integration_store
    add_counts(store, 1)
    lake = Lake(store, settings_for(store, tmp_path))
    lake.cycle()
    old = head(lake, 'minute_series_v1')
    add_counts(store, 1, revision=3)
    lake.cycle()
    expected = lake.read('minute_series_v1')
    assert lake.compact('minute_series_v1')['rows'] == 1
    assert lake.read('minute_series_v1') == expected
    assert lake.read('minute_series_v1', old)[0]['revision'] == 2
    changed = dict(expected[0], counts=[999., 0., 2., 0.])
    with store.connect() as conn:
        lake._publish(conn, 'minute_series_v1', [], lake._parquet('minute_series_v1', [changed]))
    with pytest.raises(ValueError, match='CONFLICTING_MINUTE_REVISION'):
        lake.read('minute_series_v1')


@pytest.mark.integration
def test_cli_shadow_gate_backfill_and_reader_switch(integration_store, tmp_path, monkeypatch, capsys):
    import sys
    from traffic_platform.cli import main

    store = integration_store
    add_counts(store, 1)
    settings = settings_for(store, tmp_path)
    for name in ('database_url', 'lake_dir', 'lake_bucket_uri'):
        monkeypatch.setenv(name.upper(), getattr(settings, name))
    monkeypatch.setattr(sys, 'argv', ['traffic-platform', 'lake-cycle'])
    assert main() is None
    capsys.readouterr()
    monkeypatch.setattr(sys, 'argv', ['traffic-platform', 'lake-verify-minutes'])
    main()
    assert json.loads(capsys.readouterr().out)['passed'] is True
    lake = Lake(store, settings)
    monkeypatch.setattr(sys, 'argv', ['traffic-platform', 'lake-backfill-minutes',
                                     '--commit-id', head(lake, 'minute_features')])
    main()
    assert json.loads(capsys.readouterr().out)['rows'] == 1
    path = tmp_path / 'selection.json'
    for dataset in ('minute_series_v1', 'minute_features'):
        monkeypatch.setenv('LAKE_MINUTE_DATASET', dataset)
        monkeypatch.setattr(sys, 'argv', ['traffic-platform', 'lake-read-minutes', '--output', str(path)])
        main()
        report = json.loads(capsys.readouterr().out)
        assert report['dataset'] == dataset
        rows = json.loads(path.read_text())
        assert ('missing' in rows[0]) == (dataset == 'minute_series_v1')
