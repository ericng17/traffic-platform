import json
from datetime import timedelta
from types import SimpleNamespace

import pytest
from PIL import Image

from traffic_platform.contracts import CountEvent, ImageEvent, canonical, digest, utc
from traffic_platform.live_counts import check, cohort_nodes, gpu_evidence, minute_oracle
from traffic_platform.lake_service import Lake
from traffic_platform.sources import SourceCache, sha256_file
from traffic_platform.streaming import ingest_partition
from traffic_platform.worker import FixtureDetector, process_images

from test_lake import settings_for


def test_oracle_utc_boundary_errors_and_real_zero_are_distinct():
    def observation(identity, camera, timestamp, counts):
        return CountEvent(event_id=digest([identity, 'd']), image_id=identity, detector_id='d',
                          camera_id=camera, captured_at=timestamp, status='ok' if counts is not None else 'error',
                          counts=counts, error=None if counts is not None else 'IMAGE_DECODE_ERROR')
    rows = minute_oracle([
        observation('1', 'zero', '2026-12-14T17:00:05+07:00', [0, 0, 0, 0]),
        observation('2', 'zero', '2026-12-14T10:00:18Z', [0, 0, 0, 0]),
        observation('3', 'error', '2026-12-14T10:00:59Z', None),
        observation('4', 'error', '2026-12-14T10:01:00Z', [2, 0, 0, 0]),
    ])
    zero = next(r for r in rows.values() if r['camera_id'] == 'zero')
    assert zero['counts'] == [0., 0., 0., 0.] and not zero['missing'] and zero['eligible']
    assert zero['span_seconds'] == 13
    errors = [r for r in rows.values() if r['camera_id'] == 'error']
    assert len(errors) == 2
    assert errors[0]['counts'] is None and errors[0]['missing'] and not errors[0]['eligible']
    assert errors[1]['minute_end'] - errors[0]['minute_end'] == 60
    assert not gpu_evidence(None, 'fixture-v1')
    assert not gpu_evidence({'detector_id': 'fixture-v1', 'gpu_available': True}, 'fixture-v1')


@pytest.mark.parametrize('start,stop', [
    ('2026-12-14T10:00:01Z', '2026-12-14T10:01:00Z'),
    ('2026-12-14T10:00:00Z', '2026-12-14T09:00:00Z'),
    ('2026-12-14T10:00:00Z', '2026-12-14T17:00:00Z'),
])
def test_reconcile_rejects_invalid_window_before_database(start, stop):
    with pytest.raises(ValueError, match='WINDOW'):
        check(None, None, 'd', start, stop, ['c'])


@pytest.fixture
def new_image_flow(integration_store, tmp_path):
    store = integration_store
    settings = settings_for(store, tmp_path)
    nodes = cohort_nodes('config/cameras/cohort-28.json')
    start = utc('2026-12-14T10:00:00Z')
    picture, corrupt = tmp_path / 'red.jpg', tmp_path / 'bad.jpg'
    Image.new('RGB', (40, 30), 'red').save(picture)
    corrupt.write_bytes(b'not a jpeg')
    images = []
    for camera in nodes:
        for second in (5, 18):
            images.append(ImageEvent(image_id=digest([camera, second]), camera_id=camera,
                captured_at=start + timedelta(seconds=second), image_uri=str(picture), image_sha256=sha256_file(picture)))
    images.append(ImageEvent(image_id='corrupt', camera_id=nodes[0], captured_at=start + timedelta(seconds=31),
                            image_uri=str(corrupt), image_sha256=sha256_file(corrupt)))
    for image in images:
        store.publish_image(settings, image)
    report = {}
    process_images(store, settings, FixtureDetector(), images, SourceCache(tmp_path / 'images'), report=report)
    assert report == {'received': 57, 'skipped': 0, 'inferred': 56, 'submitted': 57}
    with store.connect() as conn:
        # The worker must not pre-register a count and bypass the Spark ingestion transaction.
        assert conn.execute('SELECT count(*) AS n FROM image_count_records').fetchone()['n'] == 0
        counts = [r['payload'] for r in conn.execute("SELECT payload FROM outbox WHERE event_id LIKE 'count:%%'")]
    ingest_partition(({'value': canonical(row)} for row in counts), store.database_url, settings.lane)
    ingest_partition(({'value': canonical(row)} for row in counts), store.database_url, settings.lane)
    # Golden rows deliberately bridge the Spark compute boundary on the laptop; not GPU/live evidence.
    store.save_minutes(settings.lane, [dict(camera_id=camera, detector_id='fixture-v1',
        minute_end=int(start.timestamp()) + 60, revision=3 if i == 0 else 2,
        two_wheel=2, bus=0, car=1, truck=0, valid_images=2, error_images=int(i == 0),
        span_seconds=13., eligible=i != 0) for i, camera in enumerate(nodes)])
    return store, settings, nodes, start, images


@pytest.mark.integration
def test_new_images_to_counts_silver_gold_readback_retry_and_late_correction(new_image_flow, tmp_path):
    store, settings, nodes, start, images = new_image_flow
    detector = SimpleNamespace(detector_id='fixture-v1', predict_images=lambda *_: pytest.fail('already counted'))
    report = {}
    process_images(store, settings, detector, images, SourceCache(tmp_path / 'retry'), report=report)
    assert report['skipped'] == 57 and report['submitted'] == 0
    lake = Lake(store, settings)
    lake.cycle()
    before = check(store, settings, 'fixture-v1', start, start + timedelta(minutes=1), nodes, verify_remote=True)
    assert before['processing_passed'] and not before['gpu_evidence_verified'] and not before['passed']
    assert before['images'] == before['counts'] == before['silver_receipts'] == 57
    assert before['minutes'] == before['gold_receipts'] == 28
    assert before['error_counts'] == 1 and before['coverage']['observed_cameras'] == 28
    assert lake.cycle()['rows'] == 0
    # Late new image changes exactly one minute revision, then requires new scoped receipts/readback.
    late = images[0].model_copy(update={'image_id': 'late', 'captured_at': start + timedelta(seconds=44)})
    store.publish_image(settings, late)
    process_images(store, settings, FixtureDetector(), [late], SourceCache(tmp_path / 'late'))
    with store.connect() as conn:
        payload = conn.execute('SELECT payload FROM outbox WHERE event_id=%s',
                               ('count:' + digest(['late', 'fixture-v1']),)).fetchone()['payload']
    ingest_partition([{'value': canonical(payload)}], store.database_url, settings.lane)
    incomplete = check(store, settings, 'fixture-v1', start, start + timedelta(minutes=1), nodes, verify_remote=True)
    assert not incomplete['processing_passed'] and incomplete['dirty_minutes'] == 1
    store.save_minutes(settings.lane, [dict(camera_id=nodes[0], detector_id='fixture-v1',
        minute_end=int(start.timestamp()) + 60, revision=4, two_wheel=2, bus=0, car=1, truck=0,
        valid_images=3, error_images=1, span_seconds=39., eligible=False)])
    lake.cycle()
    after = check(store, settings, 'fixture-v1', start, start + timedelta(minutes=1), nodes, verify_remote=True)
    assert after['processing_passed'] and after['counts'] == 58 and not after['passed']
    assert before['remote_readback']['commits']['minute_series_v1'] != after['remote_readback']['commits']['minute_series_v1']


@pytest.mark.integration
def test_missing_receipts_and_remote_corruption_cannot_pass(new_image_flow):
    store, settings, nodes, start, _ = new_image_flow
    lake = Lake(store, settings)
    lake.cycle(datasets=('counts', 'minute_features', 'image_manifests'))
    missing = check(store, settings, 'fixture-v1', start, start + timedelta(minutes=1), nodes, verify_remote=True)
    assert not missing['processing_passed'] and missing['gold_receipts'] == 0
    lake.cycle()
    obj = lake.select_files('counts')[0]
    # A warm good local cache must not hide tampered remote bytes during acceptance.
    assert lake.read('counts')
    from pathlib import Path
    (Path(settings.lake_bucket_uri.removeprefix('file://')) / obj['object_key']).write_bytes(b'corrupt')
    bad = check(store, settings, 'fixture-v1', start, start + timedelta(minutes=1), nodes, verify_remote=True)
    assert bad['remote_readback']['state'] == 'ERROR' and not bad['processing_passed']


@pytest.mark.integration
def test_inference_output_transaction_rolls_back_whole_batch(integration_store, tmp_path):
    store, settings = integration_store, settings_for(integration_store, tmp_path)
    detector = SimpleNamespace(detector_id='invalid-output', predict_images=lambda *_: [[1, 0, 0, 0], [-1, 0, 0, 0]])
    cache = SimpleNamespace(image=lambda _: Image.new('RGB', (2, 2)))
    images = [ImageEvent(image_id=str(i), camera_id='c', captured_at='2026-12-14T10:00:05Z',
                         image_uri='file:///test.jpg') for i in range(2)]
    with pytest.raises(ValueError):
        process_images(store, settings, detector, images, cache)
    with store.connect() as conn:
        assert conn.execute('SELECT count(*) AS n FROM outbox').fetchone()['n'] == 0


@pytest.mark.integration
def test_cli_check_writes_failure_report_and_exit_two(new_image_flow, tmp_path, monkeypatch, capsys):
    from traffic_platform.cli import main
    import sys
    store, settings, _, _, _ = new_image_flow
    monkeypatch.setenv('DATABASE_URL', store.database_url)
    monkeypatch.setenv('LAKE_BUCKET_URI', settings.lake_bucket_uri)
    monkeypatch.setenv('LAKE_DIR', settings.lake_dir)
    output = tmp_path / 'report.json'
    monkeypatch.setattr(sys, 'argv', ['traffic-platform', 'live-counts-check', '--detector-id', 'fixture-v1',
        '--start', '2026-12-14T10:00:00Z', '--stop', '2026-12-14T10:01:00Z', '--output', str(output)])
    with pytest.raises(SystemExit) as error:
        main()
    assert error.value.code == 2
    assert json.loads(output.read_text())['passed'] is False
    assert json.loads(capsys.readouterr().out)['remote_readback']['state'] == 'NOT_RUN'
