import io
import json
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pytest
from PIL import Image

from traffic_platform.collector import Collector, fetch_camera, load_config, validate_jpeg
from traffic_platform.contracts import CountEvent, ImageEvent, digest, minute_end
from traffic_platform.settings import Settings

EPOCH = 1796688000 // 13 * 13


def clock(epoch=EPOCH):
    return datetime.fromtimestamp(epoch, timezone.utc)


def jpeg(seed=1):
    pixels = np.random.default_rng(seed).integers(0, 255, (288, 512, 3), dtype=np.uint8)
    buffer = io.BytesIO()
    Image.fromarray(pixels).save(buffer, format='JPEG')
    return buffer.getvalue()


def test_workload_and_cohort_are_pinned(tmp_path):
    config, nodes = load_config('config/collector-28.json')
    assert len(nodes) == 28
    assert config['capture_interval_seconds'] == 13
    assert config['aggregation_window_seconds'] == 60
    path = tmp_path / 'collector.json'
    for change, message in [({'capture_interval_seconds': 15}, 'WORKLOAD'),
                            ({'cohort_id': 'bad'}, 'CHECKSUM'),
                            ({'max_pending_bytes': 1}, 'PENDING_BYTES'),
                            ({'endpoint': 'http://camera'}, 'HTTPS')]:
        path.write_text(json.dumps({**config, **change}))
        with pytest.raises(ValueError, match=message):
            load_config(path)


def test_fetch_validates_and_bounds_public_response(monkeypatch):
    config, nodes = load_config('config/collector-28.json')
    body = jpeg()

    class Response(io.BytesIO):
        headers = {'Content-Length': str(len(body))}

    def open_request(request, timeout):
        assert nodes[0] in request.full_url and '&t=' in request.full_url
        assert 'Authorization' not in request.headers
        assert timeout == 8
        return Response(body)

    monkeypatch.setattr('traffic_platform.collector.urlopen', open_request)
    received, timestamp = fetch_camera(config, nodes[0])
    assert received == body and timestamp.tzinfo == timezone.utc
    with pytest.raises(ValueError, match='TOO_LARGE'):
        fetch_camera({**config, 'max_image_bytes': 5000}, nodes[0])
    with pytest.raises(ValueError, match='HEADER'):
        validate_jpeg(b'<html>' * 1000, 5 * 1024**2)
    with pytest.raises((ValueError, OSError)):
        validate_jpeg(body[:-200], 5 * 1024**2)


def test_official_unavailable_png_is_a_source_error_not_an_observation():
    body = (Path(__file__).parent / 'fixtures/source-image-unavailable.png').read_bytes()
    with pytest.raises(ValueError, match='SOURCE_IMAGE_UNAVAILABLE'):
        validate_jpeg(body, 5 * 1024**2)


@pytest.fixture
def collector(integration_store, tmp_path):
    config, nodes = load_config('config/collector-28.json')
    config = {**config, 'bucket_uri': (tmp_path / 'objects').as_uri()}
    settings = Settings(database_url=integration_store.database_url)
    result = Collector(integration_store, settings, config, nodes)
    result.plan(EPOCH)
    return result


def slots(collector, state=None):
    with collector.store.connect() as conn:
        return conn.execute('SELECT * FROM collector_slots WHERE collector_id=%s '
                            'AND (%s::text IS NULL OR state=%s) ORDER BY scheduled_epoch,camera_id',
                            (collector.id, state, state)).fetchall()


def queued(collector):
    with collector.store.connect() as conn:
        return conn.execute('SELECT * FROM outbox').fetchall()


def retry_now(collector):
    with collector.store.connect() as conn:
        conn.execute('UPDATE collector_slots SET retry_at=now()')


class ProcessDeath(BaseException):
    pass


def die():
    raise ProcessDeath()


def restart(collector):
    return Collector(collector.store, collector.settings, collector.config, collector.nodes)


def test_spool_survives_restart_and_upload_before_ready_crash(collector):
    row = slots(collector, 'planned')[0]
    body = jpeg()
    collector.accept(row, body, clock(EPOCH + 3))
    collector = restart(collector)
    with pytest.raises(ProcessDeath):
        collector.drain_once(after_upload=die)
    pending = slots(collector, 'captured')[0]
    assert bytes(pending['image_bytes']) == body
    assert not queued(collector)
    target = collector.objects.root / pending['object_key']
    assert target.read_bytes() == body
    assert restart(collector).drain_once()
    assert len(queued(collector)) == 1
    enqueued = slots(collector, 'enqueued')[0]
    assert enqueued['image_bytes'] is None and enqueued['object_ready_at'] is not None
    event = ImageEvent.model_validate(queued(collector)[0]['payload'])
    assert event.captured_at == clock(EPOCH + 3) and event.image_uri == target.as_uri()
    assert not restart(collector).drain_once()


def test_outbox_and_progress_commit_together(collector):
    collector.accept(slots(collector)[0], jpeg(), clock())
    with pytest.raises(ProcessDeath):
        collector.drain_once(before_commit=die)
    assert not queued(collector) and len(slots(collector, 'uploaded')) == 1
    assert restart(collector).drain_once()
    assert len(queued(collector)) == 1
    # Retrying a durable capture result cannot modify its identity or overwrite its bytes.
    collector.accept(slots(collector)[0], jpeg(2), clock(EPOCH + 1))
    assert len(queued(collector)) == 1


def test_upload_failure_never_publishes_and_later_recovers(collector, monkeypatch):
    collector.accept(slots(collector)[0], jpeg(), clock())
    real_put = collector.objects.put_verified
    monkeypatch.setattr(collector.objects, 'put_verified', lambda *args: (_ for _ in ()).throw(OSError()))
    collector.drain_once()
    assert not queued(collector)
    row = slots(collector, 'captured')[0]
    assert row['attempts'] == 1 and row['image_bytes'] and row['error'] == 'OSError'
    assert not collector.drain_once()  # retry is delayed, avoiding a busy loop
    monkeypatch.setattr(collector.objects, 'put_verified', real_put)
    retry_now(collector)
    assert collector.drain_once() and len(queued(collector)) == 1


def test_remote_collision_keeps_spooled_image_and_no_ready(collector):
    collector.accept(slots(collector)[0], jpeg(), clock())
    row = slots(collector, 'captured')[0]
    path = collector.objects.root / row['object_key']
    path.parent.mkdir(parents=True)
    path.write_bytes(b'conflicting immutable object')
    collector.drain_once()
    assert not queued(collector) and slots(collector, 'captured')[0]['image_bytes']
    assert path.read_bytes() == b'conflicting immutable object'


def test_scheduler_records_downtime_and_pins_config(collector):
    collector.plan(EPOCH + 13 * 4)
    assert len(slots(collector, 'missed')) == 28 * 4
    assert {row['error'] for row in slots(collector, 'missed')} == {'CAPTURE_WINDOW_ELAPSED'}
    assert len(slots(collector, 'planned')) == 28
    collector.plan(EPOCH + 13 * 4)
    assert len(slots(collector)) == 28 * 5
    changed = Collector(collector.store, collector.settings,
                        {**collector.config, 'bucket_uri': 'file:///changed'}, collector.nodes,
                        objects=collector.objects)
    with pytest.raises(ValueError, match='CONFIG_CHANGED'):
        changed.plan(EPOCH + 65)
    with collector.lease():
        with pytest.raises(RuntimeError, match='ALREADY_RUNNING'):
            with restart(collector).lease():
                pass


def test_large_downtime_is_batched_without_dropping_cursor(collector):
    now = EPOCH + 13 * 300
    assert collector.plan(now)
    assert len(slots(collector)) == 28 * 257  # initial slot plus a bounded catch-up batch
    assert not collector.plan(now)
    assert len(slots(collector)) == 28 * 301
    assert len(slots(collector, 'planned')) == 28


def test_spool_backpressure_and_unchanged_images_are_reported(collector):
    body = jpeg()
    collector.config['max_pending_bytes'] = len(body) + 1
    rows = slots(collector)
    collector.accept(rows[0], body, clock())
    collector.accept(rows[1], body, clock())
    assert len(slots(collector, 'captured')) == 1
    assert len(slots(collector, 'backpressure')) == 1
    collector.config['max_pending_bytes'] = 134217728
    collector.plan(EPOCH + 13)
    newer = next(row for row in slots(collector, 'planned') if row['camera_id'] == rows[0]['camera_id'])
    collector.accept(newer, body, clock(EPOCH + 13))
    assert len(slots(collector, 'unchanged')) == 1
    report = collector.report(clock(), clock(EPOCH + 26))
    assert report['totals']['slots'] == 56
    assert report['totals']['pending_bytes'] == len(body)
    assert report['totals']['pending_upload'] == 1
    assert report['totals']['published'] == 0
    assert report['totals']['errors'] >= 2


def test_capture_errors_and_all_28_camera_metadata(collector):
    def fetch(config, camera):
        return jpeg(int(camera[-2:], 16)), clock(EPOCH + 5)

    assert collector.capture(fetch, EPOCH) == 28
    assert len(slots(collector, 'captured')) == 28
    while collector.drain_once():
        pass
    assert len(queued(collector)) == 28
    assert {row['payload']['camera_id'] for row in queued(collector)} == set(collector.nodes)
    assert len(list(collector.objects.root.rglob('*.jpg'))) == 28
    assert all('image_bytes' not in row['payload'] for row in queued(collector))
    assert all(row['image_bytes'] is None for row in slots(collector))
    collector.plan(EPOCH + 13)

    def broken(*args):
        raise TimeoutError('secret_url_must_not_be_logged')

    collector.capture(broken, EPOCH + 13)
    assert len(slots(collector, 'fetch_error')) == 28
    assert {row['error'] for row in slots(collector, 'fetch_error')} == {'TimeoutError'}


def test_unacked_metadata_also_applies_backpressure(collector):
    collector.config['max_pending_images'] = 1
    first, second = slots(collector)[:2]
    collector.accept(first, jpeg(), clock())
    collector.drain_once()
    assert slots(collector, 'enqueued')[0]['image_bytes'] is None
    collector.accept(second, jpeg(), clock())
    assert len(slots(collector, 'backpressure')) == 1
    # A rejected image must not poison camera checksum dedup after capacity recovers.
    collector.config['max_pending_images'] = 4096
    collector.plan(EPOCH + 13)
    next_slot = next(row for row in slots(collector, 'planned') if row['camera_id'] == second['camera_id'])
    collector.accept(next_slot, jpeg(), clock(EPOCH + 13))
    assert len(slots(collector, 'captured')) == 1 and not slots(collector, 'unchanged')


def test_kafka_ack_receipt_is_atomic_and_survives_hot_retirement(collector):
    from traffic_platform.bus import dispatch_once
    collector.accept(slots(collector)[0], jpeg(), clock())
    collector.drain_once()

    class Producer:
        def __init__(self, crash=False, pending=0):
            self.crash, self.pending = crash, pending
            self.sent = []

        def produce(self, topic, key, value, on_delivery):
            self.sent.append(json.loads(value))
            on_delivery(None, None)

        def poll(self, timeout):
            pass

        def flush(self, timeout):
            if self.crash:
                die()  # broker ack received, PG transaction has not committed
            return self.pending

    with pytest.raises(ProcessDeath):
        dispatch_once(collector.store, collector.settings, Producer(crash=True))
    assert queued(collector)[0]['sent_at'] is None
    assert slots(collector, 'enqueued')[0]['kafka_ack_at'] is None
    with pytest.raises(RuntimeError, match='delivery failed'):
        dispatch_once(collector.store, collector.settings, Producer(pending=1))
    producer = Producer()
    assert dispatch_once(collector.store, collector.settings, producer) == 1
    assert producer.sent[0]['image_id'] == slots(collector, 'enqueued')[0]['image_id']
    assert slots(collector, 'enqueued')[0]['kafka_ack_at'] is not None
    with collector.store.connect() as conn:
        conn.execute('DELETE FROM outbox')  # stand in for normal, receipt-gated retention
    assert not restart(collector).drain_once()
    report = collector.report(clock(), clock(EPOCH + 13))
    assert report['totals']['published'] == 1 and report['totals']['pending_kafka'] == 0


def test_backfill_keeps_capture_time_and_live_minute_boundaries(collector, tmp_path):
    from traffic_platform.sources import publish_manifest
    collector.accept(slots(collector)[0], jpeg(), clock(EPOCH + 1))
    collector.drain_once()
    event = ImageEvent.model_validate(queued(collector)[0]['payload'])
    assert minute_end('2026-12-08T00:00:59Z') == minute_end('2026-12-08T07:00:59+07:00')
    assert minute_end('2026-12-08T00:01:00Z') == minute_end('2026-12-08T00:00:59Z') + 60
    path = tmp_path / 'historical.jsonl'
    path.write_text(event.model_dump_json() + '\n')
    backfill = replace(collector.settings, lane='backfill')
    assert publish_manifest(collector.store, backfill, str(path), cache_dir=tmp_path / 'cache',
                            replay_id='history-01') == 1
    rows = queued(collector)
    assert {row['lane'] for row in rows} == {'live', 'backfill'}
    assert all(ImageEvent.model_validate(row['payload']).captured_at == event.captured_at for row in rows)
    with pytest.raises(ValueError, match='LIVE_ONLY'):
        Collector(collector.store, backfill, collector.config, collector.nodes)
    # Downstream transport duplicates are still one logical count observation.
    count = CountEvent(event_id=digest([event.image_id, 'fixture']), image_id=event.image_id,
                       camera_id=event.camera_id, captured_at=event.captured_at, detector_id='fixture',
                       counts=(1, 0, 2, 0), status='ok')
    collector.store.ingest_counts('live', [count.model_dump(mode='json')] * 2)
    with collector.store.connect() as conn:
        assert conn.execute('SELECT count(*) AS n FROM count_events').fetchone()['n'] == 1


@pytest.mark.skipif(__import__('os').getenv('RUN_COLLECTOR_KAFKA') != '1', reason='requires isolated Kafka')
def test_collector_real_kafka_delivery(collector):
    from traffic_platform.bus import dispatch_once, init_topics
    from test_integration import receive
    init_topics(collector.settings)
    collector.capture(lambda config, camera: (jpeg(), clock()), EPOCH)
    while collector.drain_once():
        pass
    assert dispatch_once(collector.store, collector.settings) == 28
    wanted = {row['image_id'] for row in slots(collector)}
    received = receive(collector.settings, 'images', wanted, 'image_id')
    for payload in received:
        event = ImageEvent.model_validate(payload)
        from traffic_platform.sources import SourceCache
        source = SourceCache(collector.objects.root / 'readback').get(event.image_uri, event.image_sha256)
        assert source.read_bytes() == jpeg()
    assert collector.report(clock(), clock(EPOCH + 13))['totals']['published'] == 28
