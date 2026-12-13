import csv
import hashlib
import json
import os
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from PIL import Image

from traffic_platform.acceptance import Benchmark, Monitor, full_minute_ends, run_benchmark
from traffic_platform.acceptance_cli import main, source_images, workload
from traffic_platform.acceptance_metrics import HostSampler, KafkaLag, distribution
from traffic_platform.contracts import ImageEvent, digest
from traffic_platform.settings import Settings
from traffic_platform.sources import SourceCache, sha256_file


def test_plan_uses_workload_and_never_connects(tmp_path, monkeypatch):
    monkeypatch.setenv('DATABASE_URL', 'this-is-not-a-database')
    assert main(['--run-id', 'plan', '--output-root', str(tmp_path)]) == 0
    root = tmp_path / 'plan'
    manifest = json.loads((root / 'run_manifest.json').read_text())
    assert len(manifest['camera_ids']) == 28 and manifest['interval_seconds'] == 13
    assert manifest['aggregation_window_seconds'] == 60
    assert manifest['expected_events'] == 28 * 554  # t=0,13,...,7189
    assert json.loads((root / 'result.json').read_text())['status'] == 'NOT_RUN'
    assert all((root / name).exists() for name in ('coverage.json', 'latency.json', 'backlog.csv', 'resources.csv'))
    with pytest.raises(FileExistsError):
        main(['--run-id', 'plan', '--output-root', str(tmp_path)])


@pytest.mark.parametrize('value', ['0', '-1', 'nan', 'inf'])
def test_bad_cadence_rejected(value, tmp_path):
    with pytest.raises(SystemExit):
        main(['--interval-seconds', value, '--output-root', str(tmp_path)])
    assert not list(tmp_path.iterdir())


def test_scale_is_explicit_and_gpu_cannot_use_fake_cameras(tmp_path):
    assert main(['--nodes', '144', '--run-id', 'scale', '--output-root', str(tmp_path)]) == 0
    manifest = json.loads((tmp_path / 'scale/run_manifest.json').read_text())
    assert manifest['synthetic_scale_nodes'] and manifest['nominal_events_per_second'] == 144 / 13
    with pytest.raises(SystemExit):
        main(['--mode', 'images-gpu', '--nodes', '144', '--output-root', str(tmp_path)])


def test_missing_gpu_is_not_run_not_fixture_pass(tmp_path, monkeypatch):
    import sys
    monkeypatch.setitem(sys.modules, 'torch', SimpleNamespace(cuda=SimpleNamespace(is_available=lambda: False)))
    assert main(['--mode', 'images-gpu', '--execute', '--run-id', 'gpu', '--output-root', str(tmp_path)]) == 2
    result = json.loads((tmp_path / 'gpu/result.json').read_text())
    assert result['status'] == 'NOT_RUN' and result['reason'] == 'GPU_NOT_AVAILABLE'
    assert not json.loads((tmp_path / 'gpu/run_manifest.json').read_text())['fixture']


def test_clock_skew_and_empty_percentiles_are_visible():
    assert distribution([])['p95'] is None
    result = distribution([-2, 1, 4], missing=1)
    assert result['negative_samples'] == 1 and result['samples'] == 3 and result['missing'] == 1
    assert result['p99'] > result['p95']
    assert len(full_minute_ends('2026-12-09T00:00:00Z', 120)) == 2
    assert len(full_minute_ends('2026-12-09T00:00:01Z', 120)) == 1
    assert not full_minute_ends('2026-12-09T00:00:59Z', 13)


def test_resource_sampler_has_real_samples_and_unknown_gpu(tmp_path, monkeypatch):
    monkeypatch.setattr(HostSampler, 'gpus', staticmethod(lambda: ([], 'NOT_AVAILABLE')))
    sampler = HostSampler(tmp_path)
    assert sampler.sample()['cpu_percent'] is None
    time.sleep(0.02)
    row = sampler.sample()
    assert row['memory_available_bytes'] > 0 and row['disk_free_bytes'] > 0
    assert row['cpu_percent'] is not None
    assert row['gpu_status'] == 'NOT_AVAILABLE' and row['gpus'] == []
    assert row['container_status'] == 'NOT_REQUESTED'


@pytest.fixture
def bench(integration_store, tmp_path):
    _, _, cameras, cohort, _ = workload('config/benchmark-28.json')
    run_id = 'test-' + uuid.uuid4().hex
    manifest = dict(run_id=run_id, mode='counts', camera_ids=cameras, detector_id=digest([run_id]),
                    expected_events=28, duration_seconds=1, started_at=datetime.now(timezone.utc).isoformat(),
                    nominal_events_per_second=28 / 13, thresholds_confirmed=False, cohort_id=cohort)
    result = Benchmark(integration_store, Settings(database_url=integration_store.database_url, lane='backfill'),
                       manifest, tmp_path)
    return result


def consume_reference(bench):
    """Test double at the Spark boundary; never reported as a real Spark execution."""
    with bench.store.connect() as conn:
        payloads = conn.execute("SELECT payload FROM outbox WHERE lane='backfill' AND payload->>'detector_id'=%s",
                                (bench.detector,)).fetchall()
        conn.execute("UPDATE outbox SET sent_at=clock_timestamp() WHERE lane='backfill' AND payload->>'detector_id'=%s",
                     (bench.detector,))
    bench.store.ingest_counts('backfill', [r['payload'] for r in payloads])
    reference_minutes(bench)


def reference_minutes(bench):
    with bench.store.connect() as conn:
        rows = conn.execute("""SELECT camera_id,detector_id,minute_end,count(*) AS revision,
          count(*) FILTER(WHERE status='ok') AS valid_images, count(*) FILTER(WHERE status='error') AS error_images,
          coalesce(EXTRACT(EPOCH FROM(max(captured_at) FILTER(WHERE status='ok')
            - min(captured_at) FILTER(WHERE status='ok'))),0)::float8 AS span_seconds,
          avg(counts[1]) AS two_wheel, avg(counts[2]) AS bus, avg(counts[3]) AS car, avg(counts[4]) AS truck
          FROM count_events WHERE lane='backfill' AND detector_id=%s GROUP BY camera_id,detector_id,minute_end""",
                            (bench.detector,)).fetchall()
    for row in rows:
        row['eligible'] = row['valid_images'] >= 2 and row['span_seconds'] >= 10 and row['error_images'] == 0
    bench.store.save_minutes('backfill', rows)


def seed(bench):
    bench.register()
    rows = bench.plan_tick(0, datetime.now(timezone.utc))
    bench.emit_counts(rows)
    return rows


def test_missing_events_fail_and_unrelated_lane_data_does_not_pollute(bench):
    seed(bench)
    initial = bench.report()
    assert initial['status'] == 'FAIL' and initial['final']['pending_raw'] == 28
    with bench.store.connect() as conn:
        bench.store.enqueue(conn, 'backfill', 'unrelated', 'topic', 'key', {'unrelated': True})
        bench.store.dead_letter(conn, 'backfill', 'other', {'detector_id': 'another-detector'}, 'irrelevant')
    consume_reference(bench)
    result = bench.report()
    assert result['status'] == 'PASS'
    assert result['final']['lane_pending_outbox'] == 1 and result['final']['pending_outbox'] == 0
    assert result['final']['run_dead_letters'] == 0
    assert result['full_live_acceptance'] == 'NOT_RUN'
    coverage = json.loads((bench.output / 'coverage.json').read_text())
    assert len(coverage['cameras']) == 28 and coverage['eligible_ratio'] is None


def test_wrong_mean_or_conflicting_payload_fails(bench):
    seed(bench)
    consume_reference(bench)
    assert bench.report()['status'] == 'PASS'
    with bench.store.connect() as conn:
        conn.execute("UPDATE minute_features SET counts[1]=999 WHERE detector_id=%s", (bench.detector,))
    assert bench.report()['invalid_minute_aggregates'] == 28
    with bench.store.connect() as conn:
        conn.execute("UPDATE count_events SET payload=jsonb_set(payload,'{counts}','[99,0,1,0]') WHERE detector_id=%s",
                     (bench.detector,))
    assert bench.report()['payload_mismatches'] == 28


def test_negative_clock_is_not_clamped_into_pass(bench):
    seed(bench)
    consume_reference(bench)
    with bench.store.connect() as conn:
        conn.execute("UPDATE count_events SET created_at=created_at-interval '1 hour' WHERE detector_id=%s",
                     (bench.detector,))
    result = bench.report()
    assert result['status'] == 'FAIL' and result['clock_skew_samples'] == 28


def test_confirmed_resource_threshold_failure_changes_result(bench, monkeypatch):
    emit = bench.emit_counts
    bench.manifest.update(thresholds_confirmed=True, thresholds={'minimum_available_memory_bytes': 1e30})

    def emit_and_consume(rows):
        emit(rows)
        consume_reference(bench)

    monkeypatch.setattr(bench, 'emit_counts', emit_and_consume)
    result = run_benchmark(bench, 0.02, 13, 0.05, Monitor(bench, 0.01))
    assert result['status'] == 'FAIL'
    assert result['threshold_checks']['minimum_available_memory_bytes']['status'] == 'FAIL'


def test_full_minute_coverage_denominator_keeps_missing_cameras(bench):
    start = datetime(2026, 12, 9, tzinfo=timezone.utc)
    bench.manifest.update(started_at=start.isoformat(), duration_seconds=120, expected_events=56)
    bench.register()
    for tick, second in enumerate((5, 18)):
        rows = bench.plan_tick(tick, start)
        bench.submit([(row, start.replace(second=second), (2, 0, 1, 0), None, {}, False) for row in rows])
    consume_reference(bench)
    bench.report()
    coverage = json.loads((bench.output / 'coverage.json').read_text())
    assert coverage['expected_camera_minutes'] == 56
    assert coverage['eligible_camera_minutes'] == 28 and coverage['eligible_ratio'] == 0.5


def test_bounded_drain_timeout_preserves_reports(bench):
    monitor = Monitor(bench, 0.02)
    result = run_benchmark(bench, 0.05, 13, 0.05, monitor)
    assert result['status'] == 'FAIL' and result['error'] == 'DRAIN_TIMEOUT'
    assert len(list(csv.DictReader((bench.output / 'resources.csv').open()))) >= 2
    assert len(list(csv.DictReader((bench.output / 'backlog.csv').open()))) >= 2


def test_execute_cli_writes_complete_bundle_with_external_reference(bench, monkeypatch):
    monkeypatch.setenv('DATABASE_URL', bench.store.database_url)
    emit = Benchmark.emit_counts

    def emit_and_consume(instance, rows):
        emit(instance, rows)
        consume_reference(instance)  # explicit test double for the external pipeline

    monkeypatch.setattr(Benchmark, 'emit_counts', emit_and_consume)
    assert main(['--execute', '--run-id', 'cli-reference', '--output-root', str(bench.output),
                 '--duration-seconds', '0.03']) == 0
    root = bench.output / 'cli-reference'
    result = json.loads((root / 'result.json').read_text())
    assert result['status'] == 'PASS' and result['slo_acceptance'] == 'NOT_RUN'
    manifest = json.loads((root / 'run_manifest.json').read_text())
    assert manifest['runtime_settings']['lane'] == 'backfill'
    assert all((root / name).exists() for name in ('summary.md', 'latency.json', 'coverage.json',
                                                  'resources_summary.json', 'backlog_summary.json'))


def test_late_scheduler_slots_are_reported_not_burst_caught_up(bench, monkeypatch):
    emit = bench.emit_counts
    bench.manifest['expected_events'] = 56

    def slow_emit(rows):
        emit(rows)
        time.sleep(0.06)

    monkeypatch.setattr(bench, 'emit_counts', slow_emit)
    result = run_benchmark(bench, 0.04, 0.02, 0.01, Monitor(bench, 0.01))
    assert result['final']['missed'] == 28 and result['status'] == 'FAIL'


def test_replay_sources_require_checksum_complete_cohort_and_unique_identity(bench):
    sources = make_sources(bench)
    path = bench.output / 'sources.jsonl'
    assert len(source_images(path, sha256_file(path), bench.manifest['camera_ids'])) == 28
    with pytest.raises(ValueError, match='CHECKSUM'):
        source_images(path, '0' * 64, bench.manifest['camera_ids'])
    one = next(iter(sources.values()))[0]
    path.write_text(one.model_dump_json() + '\n')
    with pytest.raises(ValueError, match='ENTIRE_COHORT'):
        source_images(path, sha256_file(path), bench.manifest['camera_ids'])


def make_sources(bench):
    path = bench.output / 'frame.jpg'
    Image.new('RGB', (512, 288), color=(150, 0, 0)).save(path)
    rows = [ImageEvent(image_id='historical-' + camera, camera_id=camera,
                       captured_at='2026-11-30T00:00:05Z', image_uri=path.as_uri(),
                       image_sha256=hashlib.sha256(path.read_bytes()).hexdigest())
            for camera in bench.manifest['camera_ids']]
    manifest = bench.output / 'sources.jsonl'
    manifest.write_text(''.join(event.model_dump_json() + '\n' for event in rows))
    return {event.camera_id: [event] for event in rows}


def test_gpu_adapter_instrumentation_with_explicit_test_double_keeps_history(bench, monkeypatch):
    torch = pytest.importorskip('torch')
    monkeypatch.setattr(torch.cuda, 'synchronize', lambda: None)
    bench.manifest['mode'] = 'images-gpu'
    sources = make_sources(bench)
    bench.register()
    rows = bench.plan_tick(0, datetime.now(timezone.utc))
    detector = SimpleNamespace(roi=SimpleNamespace(check_size=lambda *args: None),
                               predict_images=lambda events, images: [((2, 0, 1, 0), False) for _ in events])
    bench.emit_images(rows, sources, detector, SourceCache(bench.output / 'cache'), 16)
    with bench.store.connect() as conn:
        row = conn.execute('SELECT captured_at,inference_seconds,download_seconds,decode_seconds '
                           'FROM acceptance_events WHERE run_id=%s LIMIT 1', (bench.run_id,)).fetchone()
    assert row['captured_at'].isoformat().startswith('2026-11-30')
    assert all(row[key] >= 0 for key in ('inference_seconds', 'download_seconds', 'decode_seconds'))
    consume_reference(bench)
    assert bench.report()['status'] == 'PASS'


@pytest.mark.skipif(os.getenv('RUN_COLLECTOR_KAFKA') != '1', reason='requires isolated Kafka')
def test_runner_real_kafka_transport_with_reference_aggregation(bench):
    from confluent_kafka import Consumer
    from traffic_platform.bus import dispatch_once, init_topics
    init_topics(bench.settings)
    duration = 26 if os.getenv('RUN_ACCEPTANCE_NOMINAL') == '1' else 0.1
    if os.getenv('ACCEPTANCE_EVIDENCE_DIR'):
        bench.output = Path(os.environ['ACCEPTANCE_EVIDENCE_DIR'])
        bench.output.mkdir(parents=True, exist_ok=False)
    bench.manifest.update(duration_seconds=duration, expected_events=56 if duration == 26 else 28,
                          aggregation_engine='test_reference_oracle_NOT_SPARK', interval_seconds=13,
                          nominal_events_per_second=28 / 13)
    stop, errors = threading.Event(), []
    group = 'acceptance-test-' + uuid.uuid4().hex

    def worker():
        consumer = Consumer({'bootstrap.servers': bench.settings.kafka_servers, 'group.id': group,
                             'auto.offset.reset': 'earliest', 'enable.auto.commit': False})
        consumer.subscribe([bench.settings.topic('counts')])
        try:
            while not stop.is_set():
                dispatch_once(bench.store, bench.settings)
                messages = consumer.consume(256, timeout=0.1)
                payloads = [json.loads(m.value()) for m in messages if not m.error()]
                payloads = [p for p in payloads if p['detector_id'] == bench.detector]
                if payloads:
                    bench.store.ingest_counts('backfill', payloads)
                    reference_minutes(bench)
                    consumer.commit(asynchronous=False)
        except Exception as error:
            errors.append(error)
        finally:
            consumer.close()

    background = threading.Thread(target=worker)
    background.start()
    try:
        result = run_benchmark(bench, duration, 13, 25, Monitor(bench, 0.2))
        assert result['status'] == 'PASS' and result['final']['raw'] == bench.manifest['expected_events']
        lag = KafkaLag(bench.settings, [group])
        try:
            assert lag.sample()[0]['lag'] == 0
        finally:
            lag.close()
    finally:
        stop.set()
        background.join(10)
    assert not errors
