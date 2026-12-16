import hashlib
import json
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pyarrow.parquet as pq
import pytest
from PIL import Image

from traffic_platform import bucket_inference as module


CAMERA = 'a' * 24
OTHER = 'b' * 24


def job(**values):
    return {'bucket': 'owner/photos', 'timezone': 'Asia/Ho_Chi_Minh', 'shards': 2,
            'batch_size': 2, 'poll_seconds': 60, 'reconcile_seconds': 21600,
            'queue_max_rows': 100, 'max_image_bytes': 5242880, 'max_source_attempts': 5, **values}


def item(camera=CAMERA, stamp='20261216_003000_123456', content='1'):
    return SimpleNamespace(type='file', path=f'{camera}/{stamp}.jpg', xet_hash=content*64, size=100)


class API:
    def __init__(self, items):
        self.items = items
        self.prefixes = []

    def list_bucket_tree(self, bucket, prefix, recursive):
        self.prefixes.append(prefix)
        yield from [i for i in self.items if i.path.startswith(prefix)]


class Reader:
    def read(self, rows):
        return [(row, module.ImageEvent(image_id=row['image_id'], camera_id=row['camera_id'],
                                       captured_at=row['captured_at'], image_uri='/local/test.jpg',
                                       image_sha256='f'*64), Image.new('RGB', (512, 288)), None) for row in rows]


class Detector:
    detector_id = 'cpu-test-double-not-real-yolo'

    def __init__(self):
        self.calls = []

    def predict_images(self, events, images):
        self.calls.extend(e.image_id for e in events)
        return [([2, 1, 3, 0], False) for _ in events]


def register(ledger, value):
    row = module.image_record('owner/photos', value, [CAMERA, OTHER], 'Asia/Ho_Chi_Minh')
    ledger.register(row)
    return row


def test_filename_timezone_and_real_source_identity():
    original = item(stamp='20261216_003000_123456_abcdef12')
    row = module.image_record('owner/photos', original, [CAMERA], 'Asia/Ho_Chi_Minh')
    assert row['captured_at'] == '2026-12-15T17:30:00.123456+00:00'
    changed = item(stamp='20261216_003000_123456_abcdef12', content='2')
    assert module.image_record('owner/photos', changed, [CAMERA], 'Asia/Ho_Chi_Minh')['image_id'] != row['image_id']
    with pytest.raises(ValueError, match='PATH_INVALID'):
        module.image_record('owner/photos', item(camera=OTHER), [CAMERA], 'Asia/Ho_Chi_Minh')


def test_continue_crawling_late_uploads_and_resume_without_reinference(tmp_path):
    ledger = module.Ledger(tmp_path, 'identity')
    api = API([item()])
    scanner = module.Scanner(job(), [CAMERA], ledger, api)
    detector = Detector()
    scanner.cycle(date(2026, 12, 16))
    assert module.process_batch(job(), ledger, Reader(), detector, 2) == 1
    # More images arrive while inference continues; both current-day and very old uploads count.
    api.items += [item(stamp='20261216_003013_123456', content='2'),
                  item(stamp='20261101_103000_123456', content='3')]
    scanner.cycle(date(2026, 12, 16))
    assert module.process_batch(job(), ledger, Reader(), detector, 2) == 1
    ledger.put('last_full_epoch', 0)
    scanner.cycle(date(2026, 12, 16))
    assert module.process_batch(job(), ledger, Reader(), detector, 2) == 1
    ledger.export()
    ledger.close()
    # Restart: scans may repeat, but committed images are never inferred a second time.
    ledger = module.Ledger(tmp_path, 'identity')
    module.Scanner(job(), [CAMERA], ledger, api).cycle(date(2026, 12, 16))
    assert module.process_batch(job(), ledger, Reader(), detector, 2) == 0
    parts = ledger.export()
    rows = [row for part in parts for row in pq.read_table(tmp_path/part['path']).to_pylist()]
    assert len(rows) == len({r['source_image_id'] for r in rows}) == len(detector.calls) == 3
    assert all(r['count_2wheel'] == 2 and r['count_car'] == 3 for r in rows)
    assert ledger.status()['images'] == {'ok': 3}
    assert not ledger.status()['gpu_inference_verified']
    ledger.close()


def test_day_rollover_and_repeated_listing_are_idempotent(tmp_path):
    ledger = module.Ledger(tmp_path, 'identity')
    api = API([item(stamp='20261215_235959_123456')])
    scanner = module.Scanner(job(), [CAMERA], ledger, api)
    scanner.cycle(date(2026, 12, 15))
    api.items.append(item(stamp='20261216_000001_123456', content='2'))
    scanner.cycle(date(2026, 12, 16))
    scanner.cycle(date(2026, 12, 16))
    assert ledger.pending_count() == 2
    assert any('/20261216_' in p for p in api.prefixes)
    ledger.close()


def test_queue_backpressure_recovers_without_losing_discovery(tmp_path):
    ledger = module.Ledger(tmp_path, 'identity')
    api = API([item(stamp=f'20261216_0030{i:02d}_123456', content=str(i+1)) for i in range(4)])
    config = job(queue_max_rows=2)
    scanner = module.Scanner(config, [CAMERA], ledger, api)
    detector = Detector()
    for _ in range(3):
        scanner.cycle(date(2026, 12, 16))
        assert ledger.pending_count() <= 2
        module.process_batch(config, ledger, Reader(), detector, 2)
    assert len(set(detector.calls)) == len(detector.calls) == 4
    ledger.close()


def test_source_mutation_is_flagged_instead_of_double_counted(tmp_path):
    ledger = module.Ledger(tmp_path, 'identity')
    register(ledger, item())
    register(ledger, item(content='2'))
    assert ledger.pending_count() == 1 and ledger.status()['source_alerts'] == 1
    ledger.close()


def test_gpu_error_keeps_batch_pending_and_exports_nothing(tmp_path):
    ledger = module.Ledger(tmp_path, 'identity')
    register(ledger, item())
    detector = Detector()
    detector.predict_images = lambda *_: (_ for _ in ()).throw(RuntimeError('CUDA test failure'))
    with pytest.raises(RuntimeError, match='CUDA'):
        module.process_batch(job(), ledger, Reader(), detector, 2)
    assert ledger.pending_count() == 1
    assert ledger.export() == []
    ledger.close()


def test_source_transport_retry_and_permanent_decode_error(tmp_path):
    ledger = module.Ledger(tmp_path, 'identity')
    register(ledger, item())
    reader = SimpleNamespace(read=lambda _: (_ for _ in ()).throw(ConnectionError('test')))
    module.process_batch(job(), ledger, reader, Detector(), 2)
    assert ledger.pending_count() == 1 and ledger.export() == []
    with ledger.db:
        ledger.db.execute('UPDATE images SET retry_at=0')
    reader = SimpleNamespace(read=lambda rows: [(rows[0], None, None, 'IMAGE_DECODE_ERROR')])
    module.process_batch(job(), ledger, reader, Detector(), 2)
    part = ledger.export()[0]
    row = pq.read_table(tmp_path/part['path']).to_pylist()[0]
    assert row['status'] == 'error' and row['count_car'] is None
    ledger.close()


def test_selected_outputs_only_and_corruption_is_detected(tmp_path):
    ledger = module.Ledger(tmp_path, 'identity')
    register(ledger, item())
    module.process_batch(job(), ledger, Reader(), Detector(), 2)
    first = ledger.export()
    assert ledger.export() == first
    (tmp_path/'counts/orphan.parquet').write_bytes(b'not selected')
    assert len(json.loads((tmp_path/'committed_outputs.json').read_text())['parts']) == 1
    (tmp_path/first[0]['path']).write_bytes(b'corrupted')
    with pytest.raises(ValueError, match='CORRUPT'):
        ledger.export()
    ledger.close()


def test_workspace_identity_and_same_shard_lock(tmp_path):
    ledger = module.Ledger(tmp_path, 'identity')
    with pytest.raises(ValueError, match='IDENTITY_CHANGED'):
        module.Ledger(tmp_path, 'other')
    with module.exclusive(tmp_path):
        with pytest.raises(ValueError, match='ALREADY_RUNNING'):
            with module.exclusive(tmp_path):
                pass
    ledger.close()


def test_reader_downloads_frozen_xet_version_and_computes_real_sha(tmp_path):
    import io
    stream = io.BytesIO()
    Image.new('RGB', (512, 288), 'red').save(stream, format='JPEG')
    raw = stream.getvalue()
    value = item()
    value.size = len(raw)
    row = module.image_record('owner/photos', value, [CAMERA], 'Asia/Ho_Chi_Minh')
    calls = []

    def download(bucket, files, raise_on_missing_files):
        for pinned, target in files:
            calls.append(pinned.xet_hash)
            Path(target).write_bytes(raw)

    reader = module.BucketReader(job(), tmp_path, SimpleNamespace(download_bucket_files=download))
    decoded = reader.read([row])
    assert calls == ['1'*64]
    assert decoded[0][1].image_sha256 == hashlib.sha256(raw).hexdigest()
    assert decoded[0][2].size == (512, 288)
    assert not list(tmp_path.glob('*.jpg'))


def test_real_138_policy_preflight_and_disjoint_shards():
    config, _, _, nodes, _ = module.load_job('config/inference-138.json')
    first, second = set(nodes[0::2]), set(nodes[1::2])
    assert config['shards'] == 2 and len(first) == len(second) == 69
    assert not first & second and first | second == set(nodes)


def test_hot_arrivals_are_scanned_between_full_backfill_prefixes(tmp_path):
    third = 'c' * 24
    ledger = module.Ledger(tmp_path, 'identity')
    api = API([item(camera=c, stamp='20261101_100000_123456') for c in [CAMERA, OTHER, third]])
    scanner = module.Scanner(job(full_prefixes_per_cycle=1), [CAMERA, OTHER, third], ledger, api)
    scanner.cycle(date(2026, 12, 16))
    assert ledger.get('full_cursor') == 1 and ledger.get('last_full_scan') is None
    api.items.append(item(camera=third, stamp='20261216_003000_123456', content='2'))
    scanner.cycle(date(2026, 12, 16))
    assert ledger.get('full_cursor') == 2
    assert any(row['camera_id'] == third and '2026-12-15T17:30' in row['captured_at']
               for row in ledger.pending(10))
    ledger.close()


def test_incomplete_gpu_result_never_commits_a_partial_batch(tmp_path):
    ledger = module.Ledger(tmp_path, 'identity')
    register(ledger, item())
    register(ledger, item(stamp='20261216_003013_123456', content='2'))
    detector = Detector()
    detector.predict_images = lambda *_: [([1, 2, 3, 4], False)]
    with pytest.raises(ValueError, match='CARDINALITY'):
        module.process_batch(job(), ledger, Reader(), detector, 2)
    assert ledger.pending_count() == 2 and ledger.export() == []
    ledger.close()
