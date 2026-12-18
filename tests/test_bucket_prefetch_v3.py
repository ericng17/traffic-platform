import importlib.util
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

driver_dir = Path(__file__).parents[1]/'scripts/inference'
sys.path.insert(0, str(driver_dir if driver_dir.exists() else Path(__file__).parent))
import bucket_prefetch_v3 as fast


class API:
    pass


class Reader:
    fail_ahead = False
    def __init__(self, job, directory, api):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
    def read(self, rows):
        if self.directory.name.startswith('ahead') and Reader.fail_ahead:
            Reader.fail_ahead = False
            raise ConnectionError('speculative transfer failure')
        return [(row, SimpleNamespace(image_id=row['image_id'], image_sha256='f'*64), object(), None)
                for row in rows]


class Detector:
    detector_id = 'test-only'
    def __init__(self):
        self.seen = []
    def predict_images(self, events, images):
        self.seen.extend(event.image_id for event in events)
        return [([1, 2, 3, 4], False) for event in events]


def row(i, seconds=None):
    return {'image_id': f'{i:064x}', 'path': f'camera/{i}.jpg', 'camera_id': 'camera',
            'captured_at': (datetime(2026, 12, 16, tzinfo=timezone.utc)+timedelta(seconds=i if seconds is None else seconds)).isoformat(),
            'xet_hash': 'a'*64, 'bytes': 1}


@pytest.fixture
def setup(tmp_path, monkeypatch):
    monkeypatch.setattr(fast, 'ORIGINAL_READER', Reader)
    monkeypatch.setattr(fast, 'TRANSPORT_BATCH', 32)
    Reader.fail_ahead = False
    ledger = fast.base.Ledger(tmp_path/'shard-00', 'unchanged-identity')
    for i in range(80):
        ledger.register(row(i))
    job = {'batch_size': 16, 'bucket': 'owner/images', 'max_source_attempts': 5}
    reader = fast.PrefetchReader(job, tmp_path/'shard-00/cache', API())
    detector = Detector()
    yield ledger, job, reader, detector
    reader.close()
    ledger.close()


def drain(ledger, job, reader, detector):
    for _ in range(20):
        if not ledger.pending(16):
            return
        fast.process_batch(job, ledger, reader, detector, 16)
    raise AssertionError('pending images were not drained')


def test_prefetch_commits_every_image_once_and_preserves_counts(setup):
    ledger, job, reader, detector = setup
    drain(*setup)
    assert len(detector.seen) == len(set(detector.seen)) == 80
    assert ledger.status()['images'] == {'ok': 80}
    assert reader.counters['prefetch_hits'] > 0
    assert len(reader.ready) <= 2*fast.TRANSPORT_BATCH
    for result, in ledger.db.execute('SELECT result FROM images'):
        import json
        assert json.loads(result)['count_car'] == 3


def test_failed_speculative_bulk_does_not_mark_other_rows_as_errors(setup):
    ledger, job, reader, detector = setup
    Reader.fail_ahead = True
    drain(*setup)
    assert ledger.status()['images'] == {'ok': 80}
    assert reader.counters['prefetch_failures'] == 1
    assert len(detector.seen) == len(set(detector.seen)) == 80


def test_older_arrival_during_prefetch_is_processed_without_losing_ready_rows(setup):
    ledger, job, reader, detector = setup
    fast.process_batch(job, ledger, reader, detector, 16)
    ledger.register(row(999, seconds=-100))
    drain(*setup)
    assert ledger.status()['images'] == {'ok': 81}
    assert len(detector.seen) == len(set(detector.seen)) == 81
    assert f'{999:064x}' in detector.seen


def test_stopping_prefetch_does_not_commit_uninferred_rows(setup):
    ledger, job, reader, detector = setup
    fast.process_batch(job, ledger, reader, detector, 16)
    reader.close()
    assert ledger.status()['images'] == {'ok': 16, 'pending': 64}
    resumed = Reader(job, reader.directory/'resumed', API())
    while ledger.pending(16):
        fast.base.process_batch(job, ledger, resumed, detector, 16)
    assert len(detector.seen) == len(set(detector.seen)) == 80


def test_api_pacing_spaces_bucket_calls_without_delaying_unrelated_requests():
    now = [0.0]
    def sleep(delay):
        now[0] += delay
    pacer = fast.ApiPacer(interval=1.2, clock=lambda:now[0], sleep=sleep)
    bucket = SimpleNamespace(url=SimpleNamespace(host='huggingface.co', path='/api/buckets/owner/images/tree'))
    other = SimpleNamespace(url=SimpleNamespace(host='huggingface.co', path='/buckets/owner/images/resolve/a.jpg'))
    pacer(bucket)
    pacer(other)
    assert now[0] == 0.0
    pacer(bucket)
    pacer(bucket)
    assert now[0] == pytest.approx(2.4)
    assert pacer.requests == 3


def test_queue_reprioritization_still_downloads_full_transport_batches(setup, monkeypatch):
    ledger, job, reader, detector = setup
    calls = []
    original = Reader.read
    def tracked(self, rows):
        calls.append((self.directory.name, len(rows)))
        return original(self, rows)
    monkeypatch.setattr(Reader, 'read', tracked)
    fast.process_batch(job, ledger, reader, detector, 16)
    # Existing prefetched rows are now later than a newly discovered historical block.
    for i in range(1000, 1064):
        ledger.register(row(i, seconds=-1000+i-1000))
    fast.process_batch(job, ledger, reader, detector, 16)
    demand = [size for name, size in calls if name == 'demand']
    assert demand[:2] == [fast.TRANSPORT_BATCH, fast.TRANSPORT_BATCH]
    for _ in range(30):
        if not ledger.pending(16):
            break
        fast.process_batch(job, ledger, reader, detector, 16)
        assert len(reader.ready) <= 2*fast.TRANSPORT_BATCH
        assert len(reader.futures) <= fast.DOWNLOAD_WORKERS
        assert not set(reader.ready) & reader.future_ids
    assert ledger.status()['images'] == {'ok': 144}
    assert len(detector.seen) == len(set(detector.seen)) == 144


def test_bad_speculative_extra_does_not_consume_retries_of_good_demand(setup, monkeypatch):
    ledger, job, reader, detector = setup
    original = Reader.read
    def broken_extra(self, rows):
        if self.directory.name == 'demand' and any(r['image_id'] == f'{20:064x}' for r in rows):
            raise FileNotFoundError('speculative extra unavailable')
        return original(self, rows)
    monkeypatch.setattr(Reader, 'read', broken_extra)
    fast.process_batch(job, ledger, reader, detector, 16)
    assert len(detector.seen) == 16
    assert ledger.status()['images'] == {'ok': 16, 'pending': 64}
    assert reader.counters['bulk_fallbacks'] == 1
    assert all(r[0] == 0 for r in ledger.db.execute('SELECT attempts FROM images'))


def test_two_speculative_readers_have_disjoint_plans(setup, monkeypatch):
    from concurrent.futures import Future
    ledger, job, reader, detector = setup
    # Keep submitted transfers unresolved to test scheduling independently of timing.
    submitted = []
    def submit(fn, transport, rows):
        f = Future();submitted.append((f, [r['image_id'] for r in rows]));return f
    monkeypatch.setattr(reader.pool, 'submit', submit)
    reader._schedule(set())
    assert len(submitted) == 2
    assert len(set(submitted[0][1]) & set(submitted[1][1])) == 0
    assert len(reader.future_ids) == 2*fast.TRANSPORT_BATCH
    for f, ids in submitted:
        f.set_result([])
