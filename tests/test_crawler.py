import io
import json
import shutil
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from urllib.error import HTTPError

import numpy as np
import pytest
from PIL import Image

from traffic_platform.contracts import digest
from traffic_platform.crawler_config import load_config
from traffic_platform.crawler_runtime import Crawler
from traffic_platform.crawler_spool import Spool
from traffic_platform.crawler_transport import Ingress, retry_policy
from traffic_platform.lake_storage import ObjectStore

EPOCH = 1800000000 // 13 * 13


class Crash(BaseException):
    pass


def crash():
    raise Crash()


def jpeg(seed=1):
    output = io.BytesIO()
    Image.fromarray(np.random.default_rng(seed).integers(0, 255, (288, 512, 3), dtype=np.uint8)).save(
        output, format='JPEG')
    return output.getvalue()


@pytest.fixture
def setup(tmp_path, monkeypatch):
    monkeypatch.setattr(time, 'time', lambda: EPOCH + 1)
    config, nodes = load_config('config/crawler-28.json')
    spools = []

    def make(**changes):
        spool = Spool(tmp_path / 'spool', {**config, **changes}, nodes)
        spools.append(spool)
        return spool

    yield make, ObjectStore('file://' + str(tmp_path / 'objects'))
    for spool in spools:
        spool.close()


def capture(spool, seed=1):
    row = spool.plan()[0]
    spool.accept(row, jpeg(seed), datetime.fromtimestamp(EPOCH + 1, timezone.utc))
    return row


def state(spool, image_id):
    return dict(spool.db.execute('SELECT * FROM slots WHERE image_id=?', (image_id,)).fetchone())


def test_batch_claims_are_bounded_and_ready_only_after_verified_upload(setup):
    make, objects = setup
    spool = make(upload_batch_images=2, upload_batch_bytes=8 * 1024**2)
    rows = spool.plan()[:5]
    for index, row in enumerate(rows):
        spool.accept(row, jpeg(index), datetime.fromtimestamp(EPOCH + 1, timezone.utc))
    crawler = Crawler(spool, objects)
    with ThreadPoolExecutor(max_workers=2) as pool:
        assert all(pool.map(lambda _: crawler.transfer_batch(), range(2)))
    assert sum(state(spool, row['image_id'])['state'] == 'uploaded' for row in rows) == 4
    assert sum(state(spool, row['image_id'])['state'] == 'captured' for row in rows) == 1
    assert len(list(objects.root.rglob('*.jpg'))) == 4
    assert crawler.inflight == set()


def test_failed_batch_preserves_files_and_persists_stage_backoff(setup):
    make, objects = setup
    spool = make()
    row = capture(spool)
    objects.put_many_verified = lambda *_: (_ for _ in ()).throw(TimeoutError())
    crawler = Crawler(spool, objects)
    assert crawler.transfer_batch()
    assert state(spool, row['image_id'])['state'] == 'captured'
    assert spool.path(row['image_id']).exists()
    assert not crawler.transfer_batch()
    assert crawler.inflight == set()


def test_xet_wrapped_auth_error_is_sanitized_and_slowed():
    config, _ = load_config('config/crawler-28.json')
    code, delay, permanent = retry_policy(ConnectionError(
        'Network error: HTTP status client error (401 Unauthorized), domain: https://example.test/?token=secret'),
        0, config)
    assert code == 'HTTP_401' and delay >= 300 and not permanent


def test_config_is_pinned_but_supports_144_nodes(tmp_path):
    config, nodes = load_config('config/crawler-28.json')
    assert len(nodes) == 28 and config['bucket_uri'] == 'hf://buckets/ericng17/28node_hcm_traffic'
    roster = {'node_ids': [f'camera-{i}' for i in range(144)], 'camera_count': 144}
    identity = digest(roster)
    (tmp_path / 'cohort.json').write_text(json.dumps({**roster, 'cohort_id': identity}))
    config.update(cohort_manifest='cohort.json', cohort_id=identity)
    (tmp_path / 'config.json').write_text(json.dumps(config))
    assert len(load_config(tmp_path / 'config.json')[1]) == 144
    config['api_url'] = 'http://public.example'
    (tmp_path / 'config.json').write_text(json.dumps(config))
    with pytest.raises(ValueError, match='HTTPS_OR_LOOPBACK'):
        load_config(tmp_path / 'config.json')


def test_atomic_file_survives_crash_before_ledger_ack(setup):
    make, _ = setup
    spool = make()
    row = spool.plan()[0]
    with pytest.raises(Crash):
        spool.accept(row, jpeg(), datetime.fromtimestamp(EPOCH + 1, timezone.utc), after_file=crash)
    assert state(spool, row['image_id'])['state'] == 'writing'
    spool.close()
    restored = make()
    restored.recover()
    assert state(restored, row['image_id'])['state'] == 'captured'
    assert restored.path(row['image_id']).read_bytes() == jpeg()
    assert restored.db.execute('SELECT count(*) FROM slots WHERE state="missed"').fetchone()[0] == 27


def test_incomplete_local_write_is_quarantined(setup):
    make, _ = setup
    spool = make()
    row = capture(spool)
    spool.db.execute('UPDATE slots SET state="writing" WHERE image_id=?', (row['image_id'],))
    spool.db.commit()
    spool.path(row['image_id']).write_bytes(b'partial')
    spool.recover()
    assert state(spool, row['image_id'])['error'] == 'INCOMPLETE_LOCAL_WRITE'


@pytest.mark.parametrize('boundary', ['captured', 'uploaded'])
def test_upload_and_api_lost_ack_retry_same_identity(setup, boundary):
    make, objects = setup
    spool = make()
    row = capture(spool)
    sent = []

    class API:
        def send(self, event):
            sent.append(event.model_dump(mode='json'))

    crawler = Crawler(spool, objects, API())
    if boundary == 'uploaded':
        assert crawler.transfer_once('captured')
    with pytest.raises(Crash):
        crawler.transfer_once(boundary, after_external=crash)
    assert state(spool, row['image_id'])['state'] == boundary
    assert spool.path(row['image_id']).exists()
    spool.close()
    spool = make()
    spool.recover()
    crawler = Crawler(spool, objects, API())
    assert crawler.transfer_once(boundary)
    if boundary == 'captured':
        assert crawler.transfer_once('uploaded')
    else:
        assert sent[0] == sent[1]
    assert state(spool, row['image_id'])['state'] == 'accepted'
    assert not spool.path(row['image_id']).exists()
    assert len(list(objects.root.rglob('*.jpg'))) == 1


def test_remote_collision_preserves_local_bytes_and_blocks_metadata(setup):
    make, objects = setup
    spool = make()
    row = capture(spool)
    pending = state(spool, row['image_id'])
    target = objects.root / pending['object_key']
    target.parent.mkdir(parents=True)
    target.write_bytes(b'different')
    crawler = Crawler(spool, objects)
    assert crawler.transfer_once('captured')
    assert not crawler.transfer_once('uploaded')
    assert state(spool, row['image_id'])['state'] == 'quarantined'
    assert target.read_bytes() == b'different' and spool.path(row['image_id']).exists()


def test_network_failure_never_marks_uploaded_or_deletes_file(setup):
    make, _ = setup
    spool = make()
    row = capture(spool)

    class Offline:
        def put_verified(self, *args):
            raise TimeoutError('do not persist this secret URL')

    crawler = Crawler(spool, Offline())
    assert crawler.transfer_once('captured')
    assert not crawler.transfer_once('captured')
    result = state(spool, row['image_id'])
    assert result['state'] == 'captured' and result['error'] == 'TimeoutError'
    assert spool.path(row['image_id']).exists()


def test_full_spool_and_disk_reserve_do_not_poison_dedup(setup, monkeypatch):
    make, _ = setup
    spool = make(max_pending_images=1)
    rows = spool.plan()
    now = datetime.fromtimestamp(EPOCH + 1, timezone.utc)
    assert spool.accept(rows[0], jpeg(), now)
    assert not spool.accept(rows[1], jpeg(2), now)
    assert state(spool, rows[1]['image_id'])['state'] == 'backpressure'
    assert spool.db.execute('SELECT 1 FROM camera_state WHERE camera_id=?', (rows[1]['camera_id'],)).fetchone() is None
    spool.uploaded(rows[0]['image_id'])
    spool.accepted(rows[0]['image_id'])
    usage = shutil.disk_usage(spool.root)
    monkeypatch.setattr(shutil, 'disk_usage', lambda _: usage._replace(free=0))
    assert not spool.accept(rows[2], jpeg(3), now)
    assert state(spool, rows[2]['image_id'])['state'] == 'backpressure'


def test_unchanged_is_not_fetch_error_and_survives_restart(setup, monkeypatch):
    make, _ = setup
    spool = make()
    row = capture(spool)
    spool.close()
    spool = make()
    spool.recover()
    monkeypatch.setattr(time, 'time', lambda: EPOCH + 14)
    rows = spool.plan()
    other = next(r for r in rows if r['camera_id'] == row['camera_id'])
    assert not spool.accept(other, jpeg(), datetime.fromtimestamp(EPOCH + 14, timezone.utc))
    assert state(spool, other['image_id'])['state'] == 'unchanged'


def test_downtime_clock_rollback_and_config_lock(setup, monkeypatch):
    make, _ = setup
    spool = make()
    spool.plan()
    assert spool.plan(EPOCH - 13) == []
    assert spool.plan(EPOCH + 13 * 10000)
    gap = spool.report()['downtime'][0]
    assert gap['start_slot'] == EPOCH + 13 and gap['end_slot'] == EPOCH + 130000
    assert spool.db.execute('SELECT count(*) FROM slots').fetchone()[0] == 56
    with pytest.raises(ValueError, match='CONFIG_CONFLICT'):
        make(bucket_uri='hf://buckets/some/other')
    with spool.lease(), pytest.raises(ValueError, match='ALREADY_RUNNING'):
        with make().lease():
            pass


def test_capture_validation_busy_camera_and_fair_rotation(setup):
    make, _ = setup
    spool = make()
    crawler = Crawler(spool, fetcher=lambda *_: (b'<html>' * 1000, datetime.now(timezone.utc)))
    crawler.busy.add(spool.nodes[0])
    with ThreadPoolExecutor(max_workers=4) as pool:
        for future in crawler.schedule(pool):
            future.result()
    assert spool.db.execute('SELECT count(*) FROM slots WHERE state="fetch_error"').fetchone()[0] == 27
    assert spool.db.execute('SELECT error FROM slots WHERE camera_id=?', (spool.nodes[0],)).fetchone()[0] == 'PREVIOUS_CAPTURE_BUSY'


def test_parallel_uploaders_do_not_claim_same_image(setup):
    make, objects = setup
    spool = make()
    rows = spool.plan()
    for i, row in enumerate(rows):
        spool.accept(row, jpeg(i), datetime.fromtimestamp(EPOCH + 1, timezone.utc))
    crawler = Crawler(spool, objects)
    with ThreadPoolExecutor(max_workers=4) as pool:
        assert all(pool.map(lambda _: crawler.transfer_once('captured'), range(28)))
    assert spool.db.execute('SELECT count(*) FROM slots WHERE state="uploaded"').fetchone()[0] == 28
    assert len(list(objects.root.rglob('*.jpg'))) == 28


@pytest.mark.parametrize('status,headers,minimum,permanent', [
    (429, {'Retry-After': '120'}, 120, False), (503, {}, 1, False),
    (403, {}, 300, False), (409, {}, 1, True), (422, {}, 1, True),
])
def test_safe_retry_policy(setup, status, headers, minimum, permanent):
    make, _ = setup
    config = make().config
    error = HTTPError('https://secret.invalid/token', status, 'secret', headers, None)
    code, delay, blocked = retry_policy(error, 2, config)
    assert code == f'HTTP_{status}' and delay >= minimum and blocked is permanent


def test_ingress_rejects_legacy_api_ack_before_index_exists(setup, monkeypatch):
    make, _ = setup
    spool = make()
    row = capture(spool)
    event = spool.event(state(spool, row['image_id']))

    class Response(io.BytesIO):
        status = 202

    class Opener:
        indexed = False

        def open(self, request, timeout):
            assert request.headers['Authorization'] == 'Bearer fixture'
            return Response(json.dumps({'image_id': event.image_id, 'queued': False,
                                        'indexed': self.indexed}).encode())

    opener = Opener()
    monkeypatch.setattr('traffic_platform.crawler_transport.build_opener', lambda *_: opener)
    with pytest.raises(ValueError, match='DURABLE_IMAGE_INDEX'):
        Ingress('http://localhost', 'fixture', 1).send(event)
    opener.indexed = True
    Ingress('http://localhost', 'fixture', 1).send(event)


def test_export_only_verified_and_cleanup_keeps_pending(setup, tmp_path):
    make, _ = setup
    spool = make()
    rows = spool.plan()
    for i, row in enumerate(rows[:2]):
        spool.accept(row, jpeg(i), datetime.fromtimestamp(EPOCH + 1, timezone.utc))
    spool.uploaded(rows[0]['image_id'])
    target = tmp_path / 'ready.jsonl'
    spool.export(target)
    assert [json.loads(line)['image_id'] for line in target.read_text().splitlines()] == [rows[0]['image_id']]
    spool.cleanup()
    assert spool.path(rows[1]['image_id']).exists()


def test_retry_quarantined_image_requires_original_bytes(setup):
    make, _ = setup
    spool = make()
    row = capture(spool)
    captured = state(spool, row['image_id'])
    spool.failed(captured, 'IMMUTABLE_REMOTE_OBJECT_COLLISION', 0, permanent=True)
    spool.path(row['image_id']).write_bytes(b'corrupt')
    with pytest.raises(ValueError, match='REPAIR_REQUIRED'):
        spool.retry(row['image_id'])
    spool.path(row['image_id']).write_bytes(jpeg())
    spool.retry(row['image_id'])
    restored = state(spool, row['image_id'])
    assert restored['state'] == 'captured' and restored['object_key'] == captured['object_key']
    assert restored['sha256'] == captured['sha256']


def test_api_failover_preserves_pending_spool(setup):
    make, _ = setup
    spool = make()
    row = capture(spool)
    spool.close()
    restored = make(api_url='https://platform.example')
    assert state(restored, row['image_id'])['state'] == 'captured'


def test_expired_slot_is_missed_without_fetch(setup):
    make, _ = setup
    spool = make()
    row = spool.plan(EPOCH - 13)[0]

    def fetch(*_):
        pytest.fail('must not fetch an image for a historical slot')

    Crawler(spool, fetcher=fetch).capture_one(row)
    assert state(spool, row['image_id'])['error'] == 'CAPTURE_WINDOW_ELAPSED'


def test_rate_limit_pauses_entire_upload_stage_across_restart(setup):
    make, _ = setup
    spool = make()
    rows = spool.plan()
    for i, row in enumerate(rows[:2]):
        spool.accept(row, jpeg(i), datetime.fromtimestamp(EPOCH + 1, timezone.utc))
    first = spool.pending('captured')
    spool.failed(first, 'HTTP_429', 120)
    assert spool.pending('captured') is None
    spool.close()
    restored = make()
    assert restored.pending('captured') is None
    assert restored.pending('captured', now=EPOCH + 122)
    assert restored.report()['pauses'][0]['error'] == 'HTTP_429'


@pytest.mark.parametrize('readback', ['valid', 'corrupt', 'timeout'])
def test_hf_bucket_readback_gates_ready_metadata(setup, readback):
    make, _ = setup
    spool = make()
    original = capture(spool)
    row = state(spool, original['image_id'])
    calls, remote, sent = [], {}, []

    class BucketAPI:
        def batch_bucket_files(self, bucket_id, *, add):
            assert bucket_id == 'ericng17/28node_hcm_traffic'
            calls.append('upload')
            for source, key in add:
                assert key == row['object_key'] and row['image_id'] in key and row['sha256'] in key
                assert key not in remote  # This path must never overwrite an existing object.
                remote[key] = source.read_bytes()

        def download_bucket_files(self, bucket_id, files, *, raise_on_missing_files):
            assert bucket_id == 'ericng17/28node_hcm_traffic' and raise_on_missing_files is True
            for key, target in files:
                if key not in remote:
                    calls.append('probe')
                    raise FileNotFoundError(key)
                calls.append('readback')
                if readback == 'timeout':
                    raise TimeoutError()
                target.write_bytes(remote[key] if readback == 'valid' else b'truncated download')

    class API:
        def send(self, event):
            calls.append('metadata')
            sent.append(event)

    crawler = Crawler(spool, ObjectStore(spool.config['bucket_uri'], api=BucketAPI()), API())
    assert crawler.transfer_once('captured')
    assert calls == ['probe', 'upload', 'readback']
    assert spool.path(row['image_id']).exists()
    if readback == 'valid':
        assert state(spool, row['image_id'])['state'] == 'uploaded'
        assert crawler.transfer_once('uploaded')
        assert calls[-1] == 'metadata'
        assert sent[0].image_uri == spool.config['bucket_uri'] + '/' + row['object_key']
        assert sent[0].image_sha256 == row['sha256']
        assert not spool.path(row['image_id']).exists()
    else:
        assert not crawler.transfer_once('uploaded')
        assert not sent
        assert state(spool, row['image_id'])['state'] == ('quarantined' if readback == 'corrupt' else 'captured')
