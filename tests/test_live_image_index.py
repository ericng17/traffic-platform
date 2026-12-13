from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient

from traffic_platform.api import create_app
from traffic_platform.contracts import CountEvent, ImageEvent, digest
from traffic_platform.lake_service import Lake
from traffic_platform.settings import Settings


def image(identity='image-1', seconds=0):
    return ImageEvent(image_id=identity, camera_id='camera-1',
                      captured_at=datetime(2026, 12, 10, 0, 0, seconds, tzinfo=timezone.utc),
                      image_uri='hf://buckets/ericng17/28node_hcm_traffic/test/' + identity + '.jpg',
                      image_sha256='a' * 64)


def count(source, detector='d1'):
    return CountEvent(event_id=digest([source.image_id, detector]), image_id=source.image_id,
                      camera_id=source.camera_id, captured_at=source.captured_at, detector_id=detector,
                      status='ok', counts=[1, 0, 2, 0])


def query(client, source, **kwargs):
    return client.get('/images', params={'camera_id': source.camera_id,
                      'start': source.captured_at.isoformat(),
                      'stop': (source.captured_at + timedelta(hours=1)).isoformat(), **kwargs})


@pytest.mark.integration
def test_api_durable_ack_duplicate_and_outbox_retirement(integration_store):
    store, source = integration_store, image()
    settings = Settings(database_url=store.database_url, api_token='fixture')
    client = TestClient(create_app(settings, store), headers={'Authorization': 'Bearer fixture'})
    assert TestClient(create_app(settings, store)).post('/images', json=source.model_dump(mode='json')).status_code == 401
    assert client.post('/images', json=source.model_dump(mode='json')).json() == {
        'image_id': source.image_id, 'queued': True, 'indexed': True}
    with store.connect() as conn:
        conn.execute('DELETE FROM outbox')
    assert client.post('/images', json=source.model_dump(mode='json')).json()['queued'] is False
    with store.connect() as conn:
        assert conn.execute('SELECT count(*) AS n FROM outbox').fetchone()['n'] == 0
    changed = source.model_copy(update={'image_sha256': 'b' * 64})
    assert client.post('/images', json=changed.model_dump(mode='json')).status_code == 409
    assert query(client, source).json()['items'][0]['image_sha256'] == 'a' * 64


@pytest.mark.integration
def test_index_and_outbox_rollback_together_and_concurrent_retry(integration_store, monkeypatch):
    store, source = integration_store, image()
    settings = Settings(database_url=store.database_url)
    enqueue = store.enqueue

    def fail(*args):
        raise RuntimeError('simulated outbox failure')

    monkeypatch.setattr(store, 'enqueue', fail)
    with pytest.raises(RuntimeError):
        store.publish_image(settings, source)
    with store.connect() as conn:
        assert conn.execute('SELECT count(*) AS n FROM image_records').fetchone()['n'] == 0
    monkeypatch.setattr(store, 'enqueue', enqueue)
    with ThreadPoolExecutor(max_workers=4) as pool:
        assert sum(pool.map(lambda _: store.publish_image(settings, source), range(8))) == 1
    with store.connect() as conn:
        assert conn.execute('SELECT count(*) AS n FROM outbox').fetchone()['n'] == 1


@pytest.mark.integration
def test_counts_join_before_and_after_hot_rows_are_removed(integration_store):
    store, source = integration_store, image()
    settings = Settings(database_url=store.database_url)
    store.publish_image(settings, source)
    events = [count(source, detector) for detector in ('d1', 'd2')]
    store.ingest_counts('live', [e.model_dump(mode='json') for e in events])
    client = TestClient(create_app(settings, store))
    assert len(query(client, source).json()['items'][0]['counts']) == 2
    with store.connect() as conn:
        conn.execute('DELETE FROM count_events')
    result = query(client, source).json()['items'][0]
    assert result['counts'][0]['counts'] == [1, 0, 2, 0]
    store.ingest_counts('live', [events[0].model_dump(mode='json')])
    with store.connect() as conn:
        assert conn.execute('SELECT count(*) AS n FROM count_events').fetchone()['n'] == 0
    with pytest.raises(ValueError, match='COLLISION'):
        store.ingest_counts('live', [events[0].model_copy(update={'counts': (9, 0, 2, 0)}).model_dump(mode='json')])


@pytest.mark.integration
def test_count_image_identity_and_out_of_order_arrival(integration_store):
    store, source = integration_store, image()
    event = count(source)
    store.ingest_counts('live', [event.model_dump(mode='json')])
    settings = Settings(database_url=store.database_url)
    wrong = source.model_copy(update={'camera_id': 'wrong'})
    with pytest.raises(ValueError, match='IDENTITY_MISMATCH'):
        store.publish_image(settings, wrong)
    assert store.publish_image(settings, source)
    wrong_count = count(source, 'd2').model_copy(update={'camera_id': 'wrong'})
    with pytest.raises(ValueError, match='IDENTITY_MISMATCH'):
        store.ingest_counts('live', [wrong_count.model_dump(mode='json')])


@pytest.mark.integration
def test_camera_time_pagination_and_explicit_replay(integration_store):
    store, source = integration_store, image()
    settings = Settings(database_url=store.database_url)
    for index in range(3):
        store.publish_image(settings, image('image-' + str(index), index))
    client = TestClient(create_app(settings, store))
    result = query(client, source, limit=2).json()
    assert len(result['items']) == 2 and result['next']
    second = query(client, source, limit=2, **result['next']).json()
    assert len(second['items']) == 1 and second['next'] is None
    assert query(client, source, after_image_id='x').status_code == 422
    replay = image('image-0')
    assert store.publish_image(settings, replay, replay_id='explicit-replay')
    assert not store.publish_image(settings, replay, replay_id='explicit-replay')


@pytest.mark.integration
def test_bronze_silver_lineage_survives_receipt_retirement(integration_store, tmp_path):
    store, source = integration_store, image()
    settings = Settings(database_url=store.database_url, lake_dir=str(tmp_path / 'cache'),
                        lake_bucket_uri='file://' + str(tmp_path / 'remote'))
    store.publish_image(settings, source)
    store.ingest_counts('live', [count(source).model_dump(mode='json')])
    lake = Lake(store, settings)
    lake.cycle()
    client = TestClient(create_app(settings, store))
    result = query(client, source).json()['items'][0]
    assert result['bronze_commit_id'] and result['counts'][0]['silver_commit_id']
    with store.connect() as conn:
        conn.execute('DELETE FROM lake_receipts')
        conn.execute('DELETE FROM count_events')
        conn.execute('DELETE FROM outbox')
    assert query(client, source).json()['items'][0] == result
