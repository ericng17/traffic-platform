import io
import json
import threading
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from PIL import Image

from traffic_platform import worker
from traffic_platform.contracts import ImageEvent, digest, utc
from traffic_platform.settings import Settings
from traffic_platform.sources import SourceCache, read_bytes


def event(identity='one'):
    return ImageEvent(image_id=identity, camera_id='c', captured_at='2026-12-14T10:00:05Z',
                      image_uri='hf://buckets/test/images/' + identity + '.jpg', image_sha256='a' * 64)


def empty_store():
    store = MagicMock()
    store.connect.return_value.__enter__.return_value.execute.return_value.fetchall.return_value = []
    return store


def test_preview_byte_reader_sees_new_hf_objects_without_listing(monkeypatch):
    from traffic_platform import sources
    def open_stream(uri, mode, block_size=None):
        if block_size != 0:
            raise FileNotFoundError('new object absent from cached parent listing')
        return io.BytesIO(b'new-image-bytes')
    monkeypatch.setattr(sources, 'hf_filesystem', lambda: SimpleNamespace(
        open=open_stream, invalidate_cache=lambda _: None))
    assert read_bytes('hf://buckets/test/images/new.jpg', max_bytes=100) == b'new-image-bytes'


def test_batch_failure_does_not_enqueue_or_commit_offsets(tmp_path):
    store, settings = empty_store(), Settings()
    detector = SimpleNamespace(detector_id='d', predict_images=MagicMock(side_effect=RuntimeError('GPU unavailable')))
    cache = SimpleNamespace(image=lambda _: Image.new('RGB', (2, 2)))
    consumer = MagicMock()
    message = MagicMock()
    message.error.return_value = None
    message.value.return_value = event().model_dump_json().encode()
    consumer.consume.return_value = [message]
    with pytest.raises(RuntimeError, match='GPU unavailable'):
        worker._consume(consumer, store, settings, detector, cache, 1, True, None, threading.Event(), 1)
    store.enqueue_many.assert_not_called()
    consumer.commit.assert_not_called()


def test_live_cutoff_uses_capture_time_even_when_old_metadata_arrives_now(monkeypatch, capsys):
    old = event('old')
    fresh = event('fresh').model_copy(update={'captured_at': utc('2026-12-19T16:50:00Z')})
    consumer = MagicMock()
    messages = []
    for item in (old, fresh):
        message = MagicMock()
        message.error.return_value = None
        message.value.return_value = item.model_dump_json().encode()
        messages.append(message)
    consumer.consume.return_value = messages
    process = MagicMock(return_value=1)
    monkeypatch.setattr(worker, 'process_images', process)
    worker._consume(consumer, empty_store(), Settings(), SimpleNamespace(detector_id='d'),
                    MagicMock(), 16, True, None, threading.Event(), 4, utc('2026-12-19T16:44:00Z'))
    assert process.call_args.args[3] == [fresh]
    assert json.loads(capsys.readouterr().out)['filtered_before_start'] == 1
    consumer.commit.assert_called_once_with(asynchronous=False)


@pytest.mark.parametrize('error', [ConnectionError('transport outage'), TimeoutError('slow source')])
def test_transport_outage_remains_retryable(error):
    store = empty_store()
    cache = SimpleNamespace(image=MagicMock(side_effect=error))
    detector = SimpleNamespace(detector_id='d', predict_images=MagicMock())
    with pytest.raises(type(error)):
        worker.process_images(store, Settings(), detector, [event()], cache)
    store.enqueue_many.assert_not_called()
    detector.predict_images.assert_not_called()


def test_progress_exposes_download_failure_without_count_or_commit(capsys):
    store = empty_store()
    consumer = MagicMock()
    message = MagicMock()
    message.error.return_value = None
    message.value.return_value = event().model_dump_json().encode()
    consumer.consume.return_value = [message]
    cache = SimpleNamespace(image=MagicMock(side_effect=TimeoutError('slow transport')))
    with pytest.raises(TimeoutError):
        worker._consume(consumer, store, Settings(), SimpleNamespace(detector_id='d'), cache,
                        1, True, None, threading.Event(), 1, progress_worker_id='test-worker')
    progress = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [p['phase'] for p in progress] == ['consume', 'dedup_read', 'download_decode']
    assert progress[-1]['newest_capture'] == event().captured_at.isoformat()
    consumer.commit.assert_not_called()
    store.enqueue_many.assert_not_called()


def test_bad_image_is_null_count_and_cardinality_failure_is_not_published():
    store = empty_store()
    cache = SimpleNamespace(image=MagicMock(side_effect=ValueError('IMAGE_DECODE_ERROR')))
    detector = SimpleNamespace(detector_id='d', predict_images=MagicMock())
    worker.process_images(store, Settings(), detector, [event()], cache)
    payload = store.enqueue_many.call_args.args[-1][0][-1]
    assert payload['status'] == 'error' and payload['counts'] is None
    assert payload['error'] == 'IMAGE_DECODE_ERROR'
    assert payload['event_id'] == digest(['one', 'd'])
    store.enqueue_many.reset_mock()
    cache.image.side_effect = None
    cache.image.return_value = Image.new('RGB', (2, 2))
    detector.predict_images.return_value = []
    with pytest.raises(ValueError, match='CARDINALITY'):
        worker.process_images(store, Settings(), detector, [event()], cache)
    store.enqueue_many.assert_not_called()


def test_duplicate_and_conflicting_batch_identity():
    store = empty_store()
    detector = SimpleNamespace(detector_id='d', predict_images=lambda events, _: [[0, 0, 0, 0]] * len(events))
    cache = SimpleNamespace(image=lambda _: Image.new('RGB', (2, 2)))
    assert worker.process_images(store, Settings(), detector, [event(), event()], cache) == 1
    assert len(store.enqueue_many.call_args.args[-1]) == 1
    with pytest.raises(ValueError, match='IMAGE_BATCH_ID_COLLISION'):
        worker.process_images(store, Settings(), detector, [event(), event().model_copy(update={'camera_id': 'other'})], cache)


def test_cache_lease_recovers_partial_and_blocks_second_owner(tmp_path):
    (tmp_path / 'interrupted.partial').write_bytes(b'old')
    (tmp_path / 'keep.blob').write_bytes(b'valid')
    with worker.cache_lease(tmp_path):
        assert not (tmp_path / 'interrupted.partial').exists()
        with pytest.raises(ValueError, match='ALREADY_OWNED'):
            with worker.cache_lease(tmp_path):
                pass
    with worker.cache_lease(tmp_path):
        assert (tmp_path / 'keep.blob').read_bytes() == b'valid'


def test_timestamp_bootstrap_only_applies_to_uncommitted_partitions(monkeypatch, tmp_path):
    from confluent_kafka import TopicPartition
    consumer = MagicMock()
    consumer.committed.return_value = [TopicPartition('images', 0, 72), TopicPartition('images', 1, -1001)]
    consumer.offsets_for_times.return_value = [TopicPartition('images', 1, 123)]
    consumer.consume.return_value = []
    def subscribe(topics, on_assign):
        on_assign(consumer, [TopicPartition('images', 0), TopicPartition('images', 1)])
    consumer.subscribe.side_effect = subscribe
    monkeypatch.setattr(worker, 'Consumer', lambda _: consumer)
    worker.work(empty_store(), Settings(), SimpleNamespace(detector_id='d'), tmp_path, once=True,
                start_at='2026-12-14T10:00:00Z')
    assert [p.offset for p in consumer.assign.call_args.args[0]] == [72, 123]
    assert len(consumer.offsets_for_times.call_args.args[0]) == 1
    assert consumer.offsets_for_times.call_args.args[0][0].partition == 1
    consumer.close.assert_called_once()


def test_partial_batch_results_are_atomic_on_invalid_counts():
    # Real Store uses a single transaction. This asserts the worker opens one write boundary.
    calls = []
    @contextmanager
    def connect():
        conn = MagicMock()
        conn.execute.return_value.fetchall.return_value = []
        calls.append(conn)
        yield conn
    store = SimpleNamespace(connect=connect, enqueue_many=MagicMock())
    detector = SimpleNamespace(detector_id='d', predict_images=lambda *_: [[1, 0, 0, 0], [-1, 0, 0, 0]])
    with pytest.raises(ValueError):
        worker.process_images(store, Settings(), detector, [event(), event('two')],
                              SimpleNamespace(image=lambda _: Image.new('RGB', (2, 2))))
    assert len(calls) == 1  # invalid counts are rejected before opening a write transaction


def test_policy_preflight_checks_hash_before_gpu_import(tmp_path):
    path = tmp_path / 'policy.json'
    config = json.loads(open('config/detector-28.json').read())
    (tmp_path / 'weights').write_bytes(b'wrong')
    config.update(weights='weights', roi='weights')
    path.write_text(json.dumps(config))
    with pytest.raises(ValueError, match='CHECKSUM_MISMATCH'):
        worker.detector_policy(path)


def test_corrupt_remote_cache_redownload_and_parallel_pins(monkeypatch, tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from traffic_platform import sources
    buffer = io.BytesIO()
    Image.new('RGB', (30, 20), 'red').save(buffer, format='JPEG')
    payload = buffer.getvalue()
    calls = []
    def remote_open(uri, _, **kwargs):
        assert kwargs['block_size'] == 0
        calls.append(uri)
        return io.BytesIO(payload)
    monkeypatch.setattr(sources, 'hf_filesystem', lambda: SimpleNamespace(open=remote_open))
    import hashlib
    checksum = hashlib.sha256(payload).hexdigest()
    cache = SourceCache(tmp_path, max_bytes=2048)
    first = event().model_copy(update={'image_sha256': checksum})
    target = tmp_path / (digest([first.image_uri, checksum]) + '.blob')
    target.write_bytes(b'corrupt')
    assert cache.image(first).size == (30, 20)
    assert target.read_bytes() == payload
    assert len(calls) == 1
    images = [event(str(i)).model_copy(update={'image_sha256': checksum}) for i in range(80)]
    with ThreadPoolExecutor(max_workers=4) as pool:
        assert all(image.size == (30, 20) for image in pool.map(cache.image, images))
    assert sum(p.stat().st_size for p in tmp_path.glob('*.blob')) <= cache.max_bytes
    assert not list(tmp_path.glob('*.partial')) and not cache._pins


def test_oversized_image_rejected_before_decode(tmp_path):
    path = tmp_path / 'large.jpg'
    Image.new('L', (4097, 2)).save(path)
    with pytest.raises(ValueError, match='DIMENSIONS'):
        SourceCache(tmp_path / 'cache').image(event().model_copy(update={'image_uri': str(path), 'image_sha256': None}))


def test_new_hf_object_streams_without_stale_directory_lookup(monkeypatch, tmp_path):
    from traffic_platform import sources
    import hashlib
    buffer = io.BytesIO()
    Image.new('RGB', (20, 10), 'green').save(buffer, 'JPEG')
    raw = buffer.getvalue()
    calls = []
    def open_object(uri, mode, **kwargs):
        calls.append(uri)
        if kwargs.get('block_size') != 0:
            raise FileNotFoundError('cached directory does not contain the new object')
        return io.BytesIO(raw)
    monkeypatch.setattr(sources, 'hf_filesystem', lambda: SimpleNamespace(open=open_object))
    image = event().model_copy(update={'image_sha256': hashlib.sha256(raw).hexdigest()})
    assert SourceCache(tmp_path).image(image).size == (20, 10)
    assert len(calls) == 1


def test_missing_published_hf_object_is_retryable(monkeypatch, tmp_path):
    from traffic_platform import sources
    def not_visible(*args, **kwargs):
        raise FileNotFoundError('not visible yet')
    monkeypatch.setattr(sources, 'hf_filesystem', lambda: SimpleNamespace(open=not_visible))
    store = empty_store()
    detector = SimpleNamespace(detector_id='d', predict_images=MagicMock())
    with pytest.raises(ConnectionError, match='HF_OBJECT_NOT_VISIBLE_RETRY'):
        worker.process_images(store, Settings(), detector, [event()], SourceCache(tmp_path))
    store.enqueue_many.assert_not_called()
    detector.predict_images.assert_not_called()
    assert not list(tmp_path.glob('*.partial'))
