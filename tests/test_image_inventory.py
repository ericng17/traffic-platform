import copy
import json
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient

from traffic_platform.api import create_app
from traffic_platform.contracts import digest
from traffic_platform.image_index import ImageIndex
from traffic_platform.image_inventory import build, load_inputs
from traffic_platform.settings import Settings
from traffic_platform.sources import sha256_file


def write(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), path)


@pytest.fixture
def inventory_files(tmp_path):
    root = tmp_path / 'source'
    root.mkdir()
    cohort_path = Path('config/cameras/cohort-28.json')
    nodes = json.loads(cohort_path.read_text())['node_ids']
    sources = {'fixture/raw': {'revision': 'a' * 40}, 'fixture/shards': {'revision': 'b' * 40}}
    declared = tmp_path / 'sources.json'
    declared.write_text(json.dumps({'sources': sources}))
    config = {'schema_version': 1, 'cohort_manifest': str(cohort_path), 'historical_sources_manifest': str(declared),
              'repo_id': 'fixture/counts', 'revision': 'c' * 40, 'detector_id': 'fixture-historical',
              'weights_sha256': 'd' * 64, 'roi_sha256': 'e' * 64, 'chunk_rows': 10}
    campaign = {'final': True, 'weights_sha256': config['weights_sha256'], 'runs': [],
                'total_observations': 56, 'ok': 55, 'errors': 1, 'files': {}}
    for n, (repo, spec) in enumerate(sources.items()):
        name = 'run-' + str(n)
        parser = {'image_column': 'image'} if n else {
            'filename_regex': '(?:snapshots/)?(?P<camera>[0-9a-f]{24})/(?P<timestamp>\\d{8}_\\d{6})\\.jpg',
            'timestamp_format': '%Y%m%d_%H%M%S'}
        metadata = {'final': True, 'run_id': name, 'spec_hash': str(n) * 64, 'expected_images': 28,
                    'committed_images': 28, 'sources': [{'repo_id': repo, 'revision': spec['revision'], 'files': 28,
                                                       'parser': parser}]}
        campaign['runs'].append({'run_id': name, 'spec_hash': metadata['spec_hash'], 'expected_images': 28})
        images, counts = [], []
        for i, camera in enumerate(nodes):
            at = datetime(2026, 11, 29, 16, 0, n * 13, tzinfo=timezone.utc)
            path = 'shards/frames.parquet' if n else f'snapshots/{camera}/20261129_230000.jpg'
            row_index = i if n else None
            image_id = digest([repo, spec['revision'], path, row_index])
            common = dict(source_image_id=image_id, camera_id=camera, repo_id=repo, revision=spec['revision'],
                          source_path=path, observed_at=at)
            images.append({**common, 'expected_bytes': 50000, 'source_checksum': 'f' * 64})
            failed = n == 0 and i == 0
            counts.append({**common, 'row_index': row_index, 'image_sha256': None if failed else 'f' * 64,
                           'run_id': name, 'spec_hash': metadata['spec_hash'], 'weights_sha256': config['weights_sha256'],
                           'roi_sha256': config['roi_sha256'], 'count_2wheel': None if failed else 2,
                           'count_bus': None if failed else 0, 'count_car': None if failed else 1,
                           'count_truck': None if failed else 0, 'total_vehicles': None if failed else 3,
                           'status': 'error' if failed else 'ok', 'error_code': 'BAD_JPEG' if failed else None,
                           'max_det_reached': False})
        write(root / f'source_manifests/{name}.parquet', images)
        write(root / f'data/{name}.parquet', counts)
        p = root / f'metadata/{name}.json'
        p.parent.mkdir(exist_ok=True)
        p.write_text(json.dumps(metadata))
    config_path = tmp_path / 'config.json'

    def reseal():
        for p in root.rglob('*'):
            if p.is_file() and p.name != 'campaign.json':
                campaign['files'][str(p.relative_to(root))] = {'sha256': sha256_file(p), 'bytes': p.stat().st_size}
        (root / 'campaign.json').write_text(json.dumps(campaign))
        config['campaign_sha256'] = sha256_file(root / 'campaign.json')
        config_path.write_text(json.dumps(config))

    reseal()
    return dict(config=config_path, source=root, work=tmp_path / 'build', nodes=nodes, reseal=reseal)


def test_inventory_complete_raw_and_embedded_locators_resume(inventory_files):
    f = inventory_files
    first = build(f['config'], f['source'], f['work'])
    assert first['report']['images'] == 56 and first['report']['errors'] == 1
    assert first['report']['missing_counts'] == first['report']['missing_checksum'] == 0
    assert len(first['report']['cameras']) == 28 and len(first['report']['sources']) == 2
    rows = [r for part in first['parts'] for r in pq.read_table(f['work'] / part['index']['path']).to_pylist()]
    assert len([r for r in rows if r['row_index'] is not None and r['image_column'] == 'image']) == 28
    assert next(r for r in rows if r['status'] == 'error')['counts'] is None
    assert next(r for r in rows if r['status'] == 'error')['checksum_origin'] == 'source_manifest'
    assert build(f['config'], f['source'], f['work']) == first


def test_input_checksum_and_frozen_config_are_enforced(inventory_files):
    f = inventory_files
    load_inputs(f['config'], f['source'])
    path = f['source'] / 'data/run-0.parquet'
    path.write_bytes(path.read_bytes() + b'changed')
    with pytest.raises(ValueError, match='INPUT_CHECKSUM'):
        build(f['config'], f['source'], f['work'])


@pytest.mark.parametrize('kind', ['duplicate_source', 'duplicate_count', 'camera_time', 'checksum', 'missing'])
def test_reconciliation_rejects_duplicate_missing_and_conflicting_records(inventory_files, kind):
    f = inventory_files
    path = f['source'] / ('source_manifests/run-0.parquet' if kind == 'duplicate_source' else 'data/run-0.parquet')
    rows = pq.read_table(path).to_pylist()
    if kind in ('duplicate_source', 'duplicate_count'):
        rows[1] = copy.deepcopy(rows[0])
    elif kind == 'camera_time':
        rows[1]['observed_at'] += timedelta(seconds=1)
    elif kind == 'checksum':
        rows[1]['image_sha256'] = '1' * 64
    else:
        rows.pop()
    write(path, rows)
    f['reseal']()
    with pytest.raises(ValueError, match='INVENTORY_'):
        build(f['config'], f['source'], f['work'])


@pytest.fixture
def indexed(integration_store, inventory_files, tmp_path):
    f = inventory_files
    manifest = build(f['config'], f['source'], f['work'])
    settings = Settings(database_url=integration_store.database_url, lake_dir=str(tmp_path / 'lake'),
                        lake_bucket_uri=(tmp_path / 'bucket').as_uri(), api_token='fixture-token')
    index = ImageIndex(integration_store, settings)
    return index, manifest, f


def test_publish_atomic_visibility_resume_query_and_readback(indexed):
    index, manifest, f = indexed
    partial = index.publish(f['work'], limit_parts=1)
    assert partial['state'] == 'PENDING'
    with pytest.raises(KeyError):
        index.query(manifest['inventory_id'], f['nodes'][0], '2026-11-29T16:00:00Z', '2026-11-29T16:01:00Z')
    result = index.publish(f['work'])
    assert result['state'] == 'COMMITTED' and result['images'] == 56
    again = index.publish(f['work'])
    assert again['already_committed'] and again['recovery_sha256'] == result['recovery_sha256']
    rows = index.query(manifest['inventory_id'], f['nodes'][0], '2026-11-29T16:00:00Z', '2026-11-29T16:01:00Z', 1)
    assert len(rows) == 1 and rows[0]['status'] == 'error' and rows[0]['counts'] is None
    second = index.query(manifest['inventory_id'], f['nodes'][0], '2026-11-29T16:00:00Z', '2026-11-29T16:01:00Z',
                         after=(rows[0]['captured_at'], rows[0]['image_id']))
    assert len(second) == 1 and second[0]['image_column'] == 'image' and second[0]['counts'] == [2, 0, 1, 0]
    assert second[0]['count_file_row'] == 0 and 'run-1.parquet' in second[0]['counts_uri']
    assert len(index.lake.read('image_manifests')) == 56
    with index.store.connect() as conn:
        assert conn.execute('SELECT count(*) AS n FROM count_events').fetchone()['n'] == 0
        assert conn.execute('SELECT count(*) AS n FROM outbox').fetchone()['n'] == 0


def test_index_failure_after_remote_upload_retries_without_duplicate(indexed, monkeypatch):
    index, manifest, f = indexed
    put = index.backend.put_verified
    attempts = []

    def fail_index(key, path, checksum):
        if key.startswith('indexes/') and key.endswith('.parquet'):
            attempts.append(key)
            raise OSError('injected')
        return put(key, path, checksum)

    monkeypatch.setattr(index.backend, 'put_verified', fail_index)
    with pytest.raises(OSError):
        index.publish(f['work'])
    with index.store.connect() as conn:
        assert conn.execute('SELECT count(*) AS n FROM lake_image_index').fetchone()['n'] == 0
        commits_before = conn.execute('SELECT count(*) AS n FROM lake_commits').fetchone()['n']
    monkeypatch.setattr(index.backend, 'put_verified', put)
    assert index.publish(f['work'])['images'] == 56
    with index.store.connect() as conn:
        assert conn.execute('SELECT count(*) AS n FROM lake_image_index').fetchone()['n'] == 56
        assert conn.execute('SELECT count(*) AS n FROM lake_commits').fetchone()['n'] == len(manifest['parts'])
    assert attempts and commits_before == 1


def test_restore_empty_catalog_and_cache_from_verified_remote_index(indexed):
    index, manifest, f = indexed
    result = index.publish(f['work'])
    with index.store.connect() as conn:
        before = conn.execute('SELECT image_id,record_sha256 FROM lake_image_index ORDER BY image_id').fetchall()
        conn.execute('TRUNCATE lake_history_parts,lake_history_runs,lake_image_index,lake_image_inventory_parts,lake_image_inventories,lake_receipts,'
                     'lake_commit_objects,lake_commits,lake_objects,lake_datasets,lake_local_inputs,lake_sealed_minutes')
    restored = ImageIndex(index.store, replace(index.settings, lake_dir=str(f['work'] / 'empty-cache')))
    assert restored.restore(result['recovery_key'], result['recovery_sha256'])['images'] == 56
    with index.store.connect() as conn:
        after = conn.execute('SELECT image_id,record_sha256 FROM lake_image_index ORDER BY image_id').fetchall()
    assert before == after
    assert restored.restore(result['recovery_key'], result['recovery_sha256'])['restored']


def test_committed_index_detects_tampering_and_scope_boundaries(indexed):
    index, manifest, f = indexed
    index.publish(f['work'])
    other = ImageIndex(index.store, replace(index.settings, lane='backfill'))
    with pytest.raises(KeyError):
        other.query(manifest['inventory_id'], f['nodes'][0], '2026-11-29T16:00:00Z', '2026-11-29T16:01:00Z')
    with index.store.connect() as conn:
        conn.execute('UPDATE lake_image_index SET expected_bytes=expected_bytes+1 WHERE camera_id=%s', (f['nodes'][0],))
    with pytest.raises(ValueError, match='RECORD_CHECKSUM'):
        index.query(manifest['inventory_id'], f['nodes'][0], '2026-11-29T16:00:00Z', '2026-11-29T16:01:00Z')


def test_image_query_api_auth_time_bounds_and_cursor(indexed):
    index, manifest, f = indexed
    index.publish(f['work'])
    client = TestClient(create_app(index.settings, index.store))
    params = dict(inventory_id=manifest['inventory_id'], camera_id=f['nodes'][0],
                  start='2026-11-29T16:00:00Z', stop='2026-11-29T16:01:00Z')
    headers = {'Authorization': 'Bearer fixture-token'}
    assert client.get('/lake/images', params=params).status_code == 401
    response = client.get('/lake/images', params=params, headers=headers)
    assert response.status_code == 200 and len(response.json()) == 2
    assert client.get('/lake/images', params={**params, 'limit': 1001}, headers=headers).status_code == 422
    assert client.get('/lake/images', params={**params, 'start': '2026-11-29T16:00:00'}, headers=headers).status_code == 422
    assert client.get('/lake/images', params={**params, 'inventory_id': 'unknown'}, headers=headers).status_code == 404


def test_remote_corruption_is_not_published(indexed):
    index, manifest, f = indexed
    part = manifest['parts'][0]
    path = f['work'] / part['index']['path']
    path.write_bytes(path.read_bytes() + b'corrupt')
    with pytest.raises(ValueError, match='CHECKSUM'):
        index.publish(f['work'])
    with index.store.connect() as conn:
        assert conn.execute("SELECT count(*) AS n FROM lake_image_inventories WHERE state='COMMITTED'").fetchone()['n'] == 0


def test_reference_inventory_uses_existing_hf_manifests_without_upload(indexed, monkeypatch):
    index, manifest, f = indexed

    def no_new_cloud_writes(*args):
        raise AssertionError('reference mode must never upload')

    monkeypatch.setattr(index.backend, 'put_verified', no_new_cloud_writes)
    assert index.publish_reference(f['work'], f['source'], limit_parts=1)['state'] == 'PENDING'
    result = index.publish_reference(f['work'], f['source'])
    assert result['state'] == 'COMMITTED' and result['images'] == 56
    assert result['storage_mode'] == 'reference' and not result['private_normalized_bronze_complete']
    assert index.publish_reference(f['work'], f['source'])['images'] == 56
    rows = index.query(manifest['inventory_id'], f['nodes'][0], '2026-11-29T16:00:00Z', '2026-11-29T16:01:00Z')
    assert len(rows) == 2 and all(r['inventory_storage_mode'] == 'reference' for r in rows)
    assert rows[0]['source_manifest']['uri'].endswith('source_manifests/run-0.parquet')
    assert rows[0]['bronze_commit_id'] is None
    with pytest.raises(ValueError, match='REFERENCE_MODE'):
        index.publish(f['work'])


def test_reference_index_can_rebuild_from_frozen_sources_with_empty_db_cache(indexed):
    index, manifest, f = indexed
    index.publish_reference(f['work'], f['source'])
    with index.store.connect() as conn:
        expected = conn.execute('SELECT image_id,record_sha256 FROM lake_image_index ORDER BY image_id').fetchall()
        conn.execute('TRUNCATE lake_image_index,lake_image_inventory_parts,lake_image_inventories')
    rebuilt = f['work'].parent / 'rebuilt'
    again = build(f['config'], f['source'], rebuilt)
    assert again == manifest
    restored = ImageIndex(index.store, replace(index.settings, lake_dir=str(f['work'].parent / 'empty-staging')))
    assert restored.publish_reference(rebuilt, f['source'])['images'] == 56
    with index.store.connect() as conn:
        actual = conn.execute('SELECT image_id,record_sha256 FROM lake_image_index ORDER BY image_id').fetchall()
    assert expected == actual


def test_reference_fallback_preserves_committed_managed_parts(indexed, monkeypatch):
    index, manifest, f = indexed
    assert index.publish(f['work'], limit_parts=1)['state'] == 'PENDING'
    with index.store.connect() as conn:
        first = conn.execute('SELECT * FROM lake_image_inventory_parts WHERE inventory_id=%s AND number=0',
                             (manifest['inventory_id'],)).fetchone()

    def no_new_cloud_writes(*args):
        raise AssertionError('quota fallback must not upload')

    monkeypatch.setattr(index.backend, 'put_verified', no_new_cloud_writes)
    assert index.publish_reference(f['work'], f['source'])['state'] == 'COMMITTED'
    with index.store.connect() as conn:
        assert conn.execute('SELECT * FROM lake_image_inventory_parts WHERE inventory_id=%s AND number=0',
                            (manifest['inventory_id'],)).fetchone() == first
        assert conn.execute('SELECT count(*) AS n FROM lake_image_index WHERE inventory_id=%s',
                            (manifest['inventory_id'],)).fetchone()['n'] == 56


def test_image_queries_keep_explicit_index_scope_when_lake_destination_changes(indexed, tmp_path):
    index, manifest, f = indexed
    index.publish_reference(f['work'], f['source'])
    settings = replace(index.settings, lake_bucket_uri='file://' + str(tmp_path / 'new-lake'))
    args = (manifest['inventory_id'], f['nodes'][0], '2026-11-29T16:00:00Z', '2026-11-29T16:01:00Z')
    with pytest.raises(KeyError):
        ImageIndex(index.store, settings).query(*args)
    scoped = replace(settings, image_index_bucket_uri=index.settings.lake_bucket_uri)
    assert len(ImageIndex(index.store, scoped).query(*args)) == 2
