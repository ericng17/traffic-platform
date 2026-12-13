import copy
import json
import shutil
import sqlite3
from dataclasses import replace
from datetime import timedelta

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from traffic_platform.contracts import CountEvent, digest
from traffic_platform.historical_lake import History, build, check_manifest, count_row
from traffic_platform.image_inventory import build as inventory_build
from traffic_platform.lake_service import Lake
from traffic_platform.lake_storage import ObjectStore
from traffic_platform.settings import Settings

from test_image_inventory import inventory_files  # noqa: F401


@pytest.fixture
def history_files(inventory_files):  # noqa: F811
    f = inventory_files
    inventory_build(f['config'], f['source'], f['work'])
    work = f['work'].parent / 'history'
    manifest = build(f['work'], work)
    return f, work, manifest


@pytest.fixture
def history(history_files, integration_store, tmp_path):
    settings = Settings(database_url=integration_store.database_url, lane='backfill',
                        lake_dir=str(tmp_path / 'cache'), lake_bucket_uri='file://' + str(tmp_path / 'remote'))
    return History(integration_store, settings), history_files


def test_build_counts_identity_provenance_and_minute_oracle(history_files):
    f, work, manifest = history_files
    assert manifest['images'] == 56 and manifest['errors'] == 1 and manifest['minutes'] == 28
    assert build(f['work'], work) == manifest
    counts = [r for p in manifest['parts'] if p['dataset'] == 'counts' for r in pq.read_table(work / p['path']).to_pylist()]
    assert len({r['event_id'] for r in counts}) == 56
    for row in counts:
        event = CountEvent.model_validate(json.loads(row['payload']))
        assert event.event_id == digest([event.image_id, manifest['config']['detector_id']])
    bad = next(r for r in counts if r['status'] == 'error')
    assert bad['counts'] is None and bad['error'] == 'BAD_JPEG'
    gold = [r for p in manifest['parts'] if p['dataset'] == 'minute_series_v1' for r in pq.read_table(work / p['path']).to_pylist()]
    assert all(r['revision'] == 2 for r in gold)
    assert sum(r['valid_images'] for r in gold) == 55
    assert sum(r['error_images'] for r in gold) == 1
    assert sum(r['eligible'] for r in gold) == 27
    assert all(not r['missing'] for r in gold)


def test_history_manifest_and_input_tampering(history_files):
    f, work, manifest = history_files
    wrong = copy.deepcopy(manifest)
    wrong['images'] += 1
    with pytest.raises(ValueError, match='HASH'):
        check_manifest(wrong)
    p = next((f['work'] / 'parts').rglob('*.parquet'))
    p.write_bytes(p.read_bytes() + b'corrupt')
    with pytest.raises(ValueError, match='HASH'):
        build(f['work'], work)


def test_count_projection_preserves_error_and_max_detection_flag(history_files):
    _, work, manifest = history_files
    proof = next(iter(manifest['provenance'].values()))
    source = pq.read_table(work / proof['path']).to_pylist()[0]
    source['max_det_reached'] = True
    row = count_row(source, manifest['config'], 'backfill')
    assert json.loads(row['payload'])['max_det_reached'] is True


def test_cold_history_publish_retry_verify_without_hot_rows(history):
    h, (_, work, manifest) = history
    assert h.publish(work, limit_parts=1)['state'] == 'PENDING'
    with pytest.raises(ValueError, match='NOT_COMMITTED'):
        h.verify(manifest['history_id'])
    result = h.publish(work)
    assert result['state'] == 'COMMITTED'
    assert h.publish(work) == result
    assert h.verify(manifest['history_id'])['gold_verified_from_downloaded_silver']
    with h.store.connect() as conn:
        assert conn.execute('SELECT count(*) AS n FROM count_events').fetchone()['n'] == 0
        assert conn.execute('SELECT count(*) AS n FROM minute_features').fetchone()['n'] == 0
        assert conn.execute('SELECT count(*) AS n FROM lake_receipts').fetchone()['n'] == 0
        assert conn.execute('SELECT count(*) AS n FROM lake_history_parts').fetchone()['n'] == len(manifest['parts'])
    assert len(h.lake.read('counts')) == 56
    assert h.lake.verify_minutes()['rows'] == 28
    switched = Lake(h.store, replace(h.settings, lake_minute_dataset='minute_series_v1'))
    assert len(switched.read_minutes()) == 28
    assert all('missing' in r for r in switched.read_minutes())


def test_history_retry_after_upload_before_receipt_and_lost_staging(history, monkeypatch):
    h, (_, work, manifest) = history
    real = h.backend.put_verified
    failed = False

    def outage(key, *args):
        nonlocal failed
        if key.startswith('manifests/counts/') and not failed:
            failed = True
            raise ConnectionError('manifest outage')
        return real(key, *args)

    monkeypatch.setattr(h.backend, 'put_verified', outage)
    with pytest.raises(ConnectionError):
        h.publish(work)
    shutil.rmtree(h.lake.stage)
    h.lake.stage.mkdir()
    monkeypatch.setattr(h.backend, 'put_verified', real)
    h.publish(work)
    assert h.verify(manifest['history_id'])['images'] == 56


def test_history_full_remote_restore_into_empty_catalog_cache(history, tmp_path):
    h, (_, work, manifest) = history
    result = h.publish(work)
    with h.store.connect() as conn:
        conn.execute('TRUNCATE lake_history_parts,lake_history_runs,lake_commit_objects,lake_objects,lake_commits,'
                     'lake_datasets,lake_sources,lake_receipts,lake_local_inputs,lake_image_index,'
                     'lake_image_inventory_parts,lake_image_inventories')
    restored = History(h.store, replace(h.settings, lake_dir=str(tmp_path / 'empty-restore')))
    assert restored.restore(result['recovery_key'], result['recovery_sha256'])['restored']
    assert restored.verify(manifest['history_id'])['minutes'] == 28


def test_remote_corruption_rejected_during_readback(history):
    h, (_, work, manifest) = history
    h.publish(work)
    obj = h.lake.select_files('counts')[0]
    path = h.backend.root / obj['object_key']
    path.write_bytes(path.read_bytes() + b'corrupt')
    with pytest.raises(ValueError, match='CHECKSUM'):
        h.verify(manifest['history_id'])


def test_independent_silver_oracle_rejects_wrong_gold_even_with_valid_file_hashes(history):
    h, (f, work, _) = history
    with sqlite3.connect(f['work'] / 'inventory.sqlite') as conn:
        conn.execute("UPDATE images SET c0=c0+7 WHERE status='ok'")
    manifest = build(f['work'], work)
    h.publish(work)
    with pytest.raises(ValueError, match='MINUTE_ORACLE_MISMATCH'):
        h.verify(manifest['history_id'])


def test_restore_wrong_scope_and_uncommitted_reader(history, tmp_path):
    h, (_, work, _) = history
    result = h.publish(work)
    wrong = History(h.store, replace(h.settings, lake_bucket_uri='file://' + str(tmp_path / 'different')))
    # Supply the same bytes to a different backend; the root must still reject its original scope.
    original = h.backend.root / result['recovery_key']
    target = wrong.backend.root / result['recovery_key']
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(original, target)
    with pytest.raises(ValueError, match='SCOPE'):
        wrong.restore(result['recovery_key'], result['recovery_sha256'])
    with pytest.raises(ValueError, match='BACKFILL'):
        History(h.store, replace(h.settings, lane='live'), ObjectStore(h.settings.lake_bucket_uri))


def test_utc_boundary_error_only_bucket_and_fractional_span(inventory_files, integration_store):  # noqa: F811
    f = inventory_files
    for prefix in ('data', 'source_manifests'):
        path = f['source'] / prefix / 'run-1.parquet'
        rows = pq.read_table(path).to_pylist()
        rows[0]['observed_at'] += timedelta(seconds=47)
        rows[1]['observed_at'] += timedelta(microseconds=250000)
        pq.write_table(pa.Table.from_pylist(rows), path)
    f['reseal']()
    inventory_build(f['config'], f['source'], f['work'])
    work = f['work'].parent / 'history'
    manifest = build(f['work'], work)
    assert manifest['minutes'] == 29
    settings = Settings(database_url=integration_store.database_url, lane='backfill',
                        lake_dir=str(work / 'cache'), lake_bucket_uri='file://' + str(work / 'remote'))
    h = History(integration_store, settings)
    h.publish(work)
    assert h.verify(manifest['history_id'])['passed']
    rows = h.lake.read('minute_series_v1')
    missing = [r for r in rows if r['missing']]
    assert len(missing) == 1 and missing[0]['counts'] is None
    assert missing[0]['valid_images'] == 0 and missing[0]['error_images'] == 1
    assert not missing[0]['eligible'] and missing[0]['span_seconds'] == 0
    assert any(r['span_seconds'] == 13.25 for r in rows)
