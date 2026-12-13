"""Run-scoped counts/Spark and image/GPU replay benchmarks; no live E2E claim."""

import json
import math
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from psycopg.types.json import Jsonb

from .acceptance_metrics import (
    CsvLog, HostSampler, KafkaLag, RESOURCE_COLUMNS, distribution, summarize_samples, timestamp,
)
from .contracts import CountEvent, digest, minute_end, utc

SCHEMA = """
CREATE TABLE IF NOT EXISTS acceptance_runs (
 run_id text PRIMARY KEY, detector_id text NOT NULL UNIQUE, manifest jsonb NOT NULL,
 started_at timestamptz NOT NULL DEFAULT now(), finished_at timestamptz, state text NOT NULL
);
CREATE TABLE IF NOT EXISTS acceptance_events (
 run_id text NOT NULL REFERENCES acceptance_runs(run_id), event_id text NOT NULL,
 image_id text NOT NULL, camera_id text NOT NULL, tick integer NOT NULL,
 scheduled_at timestamptz NOT NULL, captured_at timestamptz, state text NOT NULL, payload jsonb,
 minute_end bigint, processing_started_at timestamptz, enqueued_at timestamptz,
 download_seconds double precision, decode_seconds double precision, inference_seconds double precision,
 error text, PRIMARY KEY(run_id,event_id)
);
CREATE INDEX IF NOT EXISTS acceptance_minutes ON acceptance_events(run_id,minute_end,camera_id);
"""
BACKLOG_COLUMNS = ['sampled_at', 'planned', 'submitted', 'missed', 'failed', 'raw', 'raw_errors', 'pending_outbox',
                   'pending_raw', 'dirty_minutes', 'feature_observations', 'pending_lake_counts',
                   'run_dead_letters', 'lane_pending_outbox', 'lane_dirty_minutes', 'lane_lake_pending_commits',
                   'oldest_pending_outbox_seconds', 'kafka_groups', 'sample_error']


def write_json(path, value):
    path = Path(path)
    temporary = path.with_suffix(path.suffix + '.partial')
    temporary.write_text(json.dumps(value, indent=2, allow_nan=False) + '\n')
    temporary.replace(path)


def full_minute_ends(start, duration):
    """Fixed denominator includes every full UTC minute, including ones with no events."""
    epoch = utc(start).timestamp()
    return list(range(math.ceil(epoch / 60) * 60 + 60, math.floor((epoch + duration) / 60) * 60 + 1, 60))


class Benchmark:
    def __init__(self, store, settings, manifest, output):
        if settings.lane != 'backfill':
            raise ValueError('BENCHMARK_REQUIRES_BACKFILL_LANE')
        self.store, self.settings, self.manifest, self.output = store, settings, manifest, Path(output)
        self.run_id, self.detector = manifest['run_id'], manifest['detector_id']

    def register(self):
        with self.store.connect() as conn:
            conn.execute(SCHEMA)
            conn.execute('INSERT INTO acceptance_runs(run_id,detector_id,manifest,state) VALUES(%s,%s,%s,%s)',
                         (self.run_id, self.detector, Jsonb(self.manifest), 'RUNNING'))

    def plan_tick(self, tick, scheduled):
        rows = []
        with self.store.connect() as conn:
            for camera in self.manifest['camera_ids']:
                image_id = digest([self.run_id, tick, camera])
                row = dict(event_id=digest([image_id, self.detector]), image_id=image_id, camera_id=camera, tick=tick)
                conn.execute('INSERT INTO acceptance_events(run_id,event_id,image_id,camera_id,tick,scheduled_at,'
                             'state) VALUES(%s,%s,%s,%s,%s,%s,%s)',
                             (self.run_id, row['event_id'], image_id, camera, tick, scheduled, 'PLANNED'))
                rows.append(row)
        return rows

    def mark(self, rows, state, error):
        with self.store.connect() as conn:
            for row in rows:
                conn.execute('UPDATE acceptance_events SET state=%s,error=%s WHERE run_id=%s AND event_id=%s',
                             (state, error, self.run_id, row['event_id']))

    def submit(self, observations):
        with self.store.connect() as conn:
            for row, captured, counts, error, trace, saturated in observations:
                event = CountEvent(event_id=row['event_id'], image_id=row['image_id'], camera_id=row['camera_id'],
                                   detector_id=self.detector, captured_at=captured, status='error' if error else 'ok',
                                   counts=counts, error=error, max_det_reached=saturated)
                payload = event.model_dump(mode='json')
                self.store.enqueue(conn, 'backfill', 'count:' + event.event_id,
                                   self.settings.topic('counts'), event.camera_id, payload)
                conn.execute("UPDATE acceptance_events SET state='SUBMITTED',payload=%s,captured_at=%s,"
                             'minute_end=%s,enqueued_at=clock_timestamp(),processing_started_at=%s,'
                             'download_seconds=%s,decode_seconds=%s,inference_seconds=%s,error=%s '
                             'WHERE run_id=%s AND event_id=%s',
                             (Jsonb(payload), captured, minute_end(captured), trace.get('started_at'),
                              trace.get('download'), trace.get('decode'), trace.get('inference'), error,
                              self.run_id, row['event_id']))

    def emit_counts(self, rows):
        captured = datetime.now(timezone.utc)
        self.submit([(row, captured, (2, 0, 1, 0), None, {}, False) for row in rows])

    def emit_images(self, rows, sources, detector, cache, batch_size):
        import torch
        for offset in range(0, len(rows), batch_size):
            valid, decoded, observations = [], [], []
            for row in rows[offset:offset + batch_size]:
                source = sources[row['camera_id']][row['tick'] % len(sources[row['camera_id']])]
                event = source.model_copy(update={'image_id': row['image_id']})
                trace = {'started_at': timestamp()}
                try:
                    begin = time.monotonic()
                    cache.get(source.image_uri, source.image_sha256 if source.row_index is None else None)
                    trace['download'] = time.monotonic() - begin
                    begin = time.monotonic()
                    image = cache.image(event)
                    detector.roi.check_size(event.camera_id, *image.size)
                    trace['decode'] = time.monotonic() - begin
                    valid.append((row, event, trace))
                    decoded.append(image)
                except Exception as error:
                    observations.append((row, source.captured_at, None, type(error).__name__, trace, False))
            if valid:
                try:
                    torch.cuda.synchronize()
                    begin = time.monotonic()
                    values = detector.predict_images([event for _, event, _ in valid], decoded)
                    torch.cuda.synchronize()
                    if len(values) != len(valid):
                        raise ValueError('GPU_BATCH_CARDINALITY_MISMATCH')
                    duration = time.monotonic() - begin
                    for (row, event, trace), (counts, saturated) in zip(valid, values):
                        trace['inference'] = duration
                        observations.append((row, event.captured_at, counts, None, trace, saturated))
                except Exception as error:
                    self.mark([row for row, _, _ in valid], 'FAILED', 'GPU_' + type(error).__name__)
            self.submit(observations)

    def snapshot(self):
        with self.store.connect() as conn:
            row = conn.execute("""SELECT count(*) AS planned,
              count(*) FILTER(WHERE a.state='SUBMITTED') AS submitted,
              count(*) FILTER(WHERE a.state='MISSED') AS missed,
              count(*) FILTER(WHERE a.state='FAILED') AS failed,
              count(c.event_id) AS raw, count(*) FILTER(WHERE c.status='error') AS raw_errors,
              count(*) FILTER(WHERE a.state='SUBMITTED' AND o.sent_at IS NULL) AS pending_outbox,
              count(*) FILTER(WHERE a.state='SUBMITTED' AND c.event_id IS NULL) AS pending_raw,
              count(*) FILTER(WHERE c.event_id IS NOT NULL AND c.lake_commit_id IS NULL) AS pending_lake_counts,
              max(EXTRACT(EPOCH FROM(clock_timestamp()-a.enqueued_at)))
                FILTER(WHERE a.state='SUBMITTED' AND o.sent_at IS NULL) AS oldest_pending_outbox_seconds
              FROM acceptance_events a
              LEFT JOIN outbox o ON o.lane='backfill' AND o.event_id='count:'||a.event_id
              LEFT JOIN count_events c ON c.lane='backfill' AND c.event_id=a.event_id
              WHERE a.run_id=%s""", (self.run_id,)).fetchone()
            row.update(conn.execute("""SELECT
              (SELECT count(*) FROM dirty_minutes WHERE lane='backfill' AND detector_id=%s) AS dirty_minutes,
              (SELECT coalesce(sum(valid_images+error_images),0) FROM minute_features
               WHERE lane='backfill' AND detector_id=%s) AS feature_observations,
              (SELECT count(*) FROM dead_letters WHERE lane='backfill' AND (payload->>'detector_id'=%s
               OR payload->>'image_id' IN(SELECT image_id FROM acceptance_events WHERE run_id=%s))) AS run_dead_letters,
              (SELECT count(*) FROM outbox WHERE lane='backfill' AND sent_at IS NULL) AS lane_pending_outbox,
              (SELECT count(*) FROM dirty_minutes WHERE lane='backfill') AS lane_dirty_minutes,
              (SELECT count(*) FROM lake_commits WHERE lane='backfill' AND state='PENDING')
                AS lane_lake_pending_commits""",
                                    (self.detector, self.detector, self.detector, self.run_id)).fetchone())
        return {key: (float(value) if key.endswith('seconds') else int(value)) if value is not None else None
                for key, value in row.items()}

    def report(self, status_error=None):
        final = self.snapshot()
        with self.store.connect() as conn:
            mismatch = conn.execute("""SELECT count(*) AS n FROM acceptance_events a JOIN count_events c
              ON c.event_id=a.event_id AND c.lane='backfill'
              WHERE a.run_id=%s AND a.payload IS DISTINCT FROM c.payload""", (self.run_id,)).fetchone()['n']
            camera_rows = conn.execute("""SELECT a.camera_id, count(*) AS expected_slots,
              count(*) FILTER(WHERE a.state='SUBMITTED') AS submitted,
              count(c.event_id) AS accepted, count(*) FILTER(WHERE c.status='error') AS errors
              FROM acceptance_events a LEFT JOIN count_events c ON c.event_id=a.event_id AND c.lane='backfill'
              WHERE a.run_id=%s GROUP BY a.camera_id ORDER BY a.camera_id""", (self.run_id,)).fetchall()
            features = conn.execute("SELECT camera_id,minute_end,valid_images,error_images,eligible "
                                    "FROM minute_features WHERE lane='backfill' AND detector_id=%s",
                                    (self.detector,)).fetchall()
            clocks = conn.execute("""SELECT
              EXTRACT(EPOCH FROM(c.created_at-a.enqueued_at)) AS enqueue_to_raw,
              EXTRACT(EPOCH FROM(o.sent_at-a.enqueued_at)) AS enqueue_to_kafka,
              EXTRACT(EPOCH FROM(f.updated_at-a.enqueued_at)) AS enqueue_to_feature,
              EXTRACT(EPOCH FROM(a.enqueued_at-a.processing_started_at)) AS worker_to_outbox,
              EXTRACT(EPOCH FROM(a.enqueued_at-a.scheduled_at)) AS scheduled_to_outbox,
              a.download_seconds,a.decode_seconds,a.inference_seconds
              FROM acceptance_events a
              LEFT JOIN count_events c ON c.lane='backfill' AND c.event_id=a.event_id
              LEFT JOIN outbox o ON o.lane='backfill' AND o.event_id='count:'||a.event_id
              LEFT JOIN minute_features f ON f.lane='backfill' AND f.camera_id=a.camera_id
                AND f.detector_id=%s AND f.minute_end=a.minute_end
              WHERE a.run_id=%s ORDER BY a.tick,a.camera_id""", (self.detector, self.run_id)).fetchall()
            invalid_features = conn.execute("""WITH expected AS (
              SELECT camera_id,minute_end,count(*) AS revision,
                count(*) FILTER(WHERE status='ok') AS good, count(*) FILTER(WHERE status='error') AS bad,
                coalesce(EXTRACT(EPOCH FROM(max(captured_at) FILTER(WHERE status='ok')
                  - min(captured_at) FILTER(WHERE status='ok'))),0) AS span,
                avg(counts[1]) FILTER(WHERE status='ok') AS a, avg(counts[2]) FILTER(WHERE status='ok') AS b,
                avg(counts[3]) FILTER(WHERE status='ok') AS c, avg(counts[4]) FILTER(WHERE status='ok') AS d
              FROM count_events WHERE lane='backfill' AND detector_id=%s GROUP BY camera_id,minute_end)
              SELECT count(*) AS n FROM expected e LEFT JOIN minute_features f
                ON f.lane='backfill' AND f.detector_id=%s AND f.camera_id=e.camera_id AND f.minute_end=e.minute_end
              WHERE f.revision IS DISTINCT FROM e.revision OR f.valid_images IS DISTINCT FROM e.good
                OR f.error_images IS DISTINCT FROM e.bad OR abs(f.span_seconds-e.span)>1e-5
                OR f.eligible IS DISTINCT FROM (e.good>=2 AND e.span>=10 AND e.bad=0)
                OR (e.good=0 AND f.counts IS NOT NULL)
                OR (e.good>0 AND (f.counts IS NULL OR abs(f.counts[1]-e.a)>1e-6 OR abs(f.counts[2]-e.b)>1e-6
                  OR abs(f.counts[3]-e.c)>1e-6 OR abs(f.counts[4]-e.d)>1e-6))""",
                                            (self.detector, self.detector)).fetchone()['n']
        stages = {key: distribution([row[key] for row in clocks if row[key] is not None],
                                    sum(row[key] is None for row in clocks)) for key in clocks[0]} if clocks else {}
        negatives = sum(row['negative_samples'] for row in stages.values())
        expected = self.manifest['expected_events']
        correct = (final['planned'] == expected == final['submitted'] == final['raw']
                   == final['feature_observations'] and not any(final[key] for key in
                   ('missed', 'failed', 'raw_errors', 'pending_outbox', 'pending_raw', 'dirty_minutes',
                    'run_dead_letters')) and mismatch == 0 and invalid_features == 0 and negatives == 0)
        full_minutes = (full_minute_ends(self.manifest['started_at'], self.manifest['duration_seconds'])
                        if self.manifest['mode'] == 'counts' else [])
        eligible = sum(f['eligible'] for f in features if f['minute_end'] in full_minutes)
        denominator = len(full_minutes) * len(self.manifest['camera_ids'])
        coverage = {'run_id': self.run_id, 'camera_ids': self.manifest['camera_ids'], 'cameras': camera_rows,
                    'expected_camera_minutes': denominator, 'eligible_camera_minutes': eligible,
                    'eligible_ratio': eligible / denominator if denominator else None,
                    'camera_minute_scope': 'fully enclosed UTC minutes; replay uses event coverage only',
                    'feature_minutes': features}
        latency = {'run_id': self.run_id, 'units': 'seconds', 'stages': stages,
                   'clock_policy': 'Signed UTC differences retained; negatives fail correctness. '
                                   'GPU durations use monotonic clock and CUDA synchronize.',
                   'limits': ['PG row timestamps are transaction times, not exact commit instants',
                              'enqueue_to_feature observes final revision, not initial availability',
                              'inference_seconds is whole batch wall time repeated for its images',
                              'decode_seconds includes checksum, ROI validation and Parquet extraction',
                              'No measured capture-to-forecast/API latency or exposure age']}
        checks = {}
        thresholds = self.manifest.get('thresholds', {})
        observed = {'eligible_camera_minutes_ratio': coverage['eligible_ratio'],
                    'count_enqueue_to_raw_p95_seconds': stages.get('enqueue_to_raw', {}).get('p95')}
        for name, value in observed.items():
            meets = (value >= thresholds[name] if name == 'eligible_camera_minutes_ratio'
                     else value <= thresholds[name]) if name in thresholds and value is not None else None
            checks[name] = {'observed': value, 'threshold': thresholds.get(name), 'provisional_meets': meets,
                            'status': 'NOT_RUN' if meets is None or not self.manifest['thresholds_confirmed']
                            else 'PASS' if meets else 'FAIL'}
        slo_failure = any(check['status'] == 'FAIL' for check in checks.values())
        result = {'run_id': self.run_id, 'status': 'PASS' if correct and not status_error and not slo_failure else 'FAIL',
                  'mode': self.manifest['mode'], 'fixture': self.manifest['mode'] == 'counts',
                  'full_live_acceptance': 'NOT_RUN', 'error': status_error, 'final': final,
                  'payload_mismatches': mismatch, 'invalid_minute_aggregates': invalid_features,
                  'clock_skew_samples': negatives, 'expected_events': expected,
                  'nominal_events_per_second': self.manifest['nominal_events_per_second'],
                  'accepted_per_nominal_second': final['raw'] / self.manifest['duration_seconds'],
                  'scheduled_events_per_nominal_second': expected / self.manifest['duration_seconds'],
                  'threshold_checks': checks,
                  'thresholds_confirmed': self.manifest['thresholds_confirmed']}
        result['slo_acceptance'] = ('NOT_RUN' if any(c['status'] == 'NOT_RUN' for c in checks.values())
                                    else 'FAIL' if slo_failure else 'PASS')
        for name, value in [('coverage.json', coverage), ('latency.json', latency), ('correctness.json', result)]:
            write_json(self.output / name, value)
        return result


class Monitor:
    def __init__(self, benchmark, interval, containers=(), groups=()):
        self.benchmark, self.interval, self.stop = benchmark, interval, threading.Event()
        self.host, self.lag = HostSampler(benchmark.output, containers), KafkaLag(benchmark.settings, groups)
        self.backlog = CsvLog(benchmark.output / 'backlog.csv', BACKLOG_COLUMNS)
        self.resources = CsvLog(benchmark.output / 'resources.csv', RESOURCE_COLUMNS)
        self.errors = []
        self.thread = threading.Thread(target=self.loop, daemon=True)

    def sample(self):
        resources = self.host.sample()
        self.resources.append(resources)
        self.errors.extend(resources['errors'])
        if resources['container_status'] == 'ERROR':
            self.errors.append('CONTAINER_SAMPLE_ERROR')
        if self.benchmark.manifest['mode'] == 'images-gpu' and resources['gpu_status'] != 'MEASURED':
            self.errors.append('GPU_METRICS_UNAVAILABLE')
        row = {'sampled_at': timestamp(), 'kafka_groups': self.lag.sample(), 'sample_error': None}
        if any(group['status'] != 'MEASURED' for group in row['kafka_groups']):
            self.errors.append('KAFKA_LAG_UNAVAILABLE')
        try:
            row.update(self.benchmark.snapshot())
        except Exception as error:
            row['sample_error'] = type(error).__name__
            self.errors.append(row['sample_error'])
        self.backlog.append(row)

    def loop(self):
        try:
            while not self.stop.is_set():
                self.sample()
                self.stop.wait(self.interval)
        except Exception as error:
            self.errors.append(type(error).__name__)

    def close(self):
        self.stop.set()
        self.thread.join()
        self.sample()
        self.backlog.close()
        self.resources.close()
        self.lag.close()


def run_benchmark(benchmark, duration, interval, drain_timeout, monitor, detector=None, sources=None, cache=None,
                  batch_size=16):
    error = None
    benchmark.register()
    monitor.thread.start()
    started, monotonic_start = datetime.now(timezone.utc), time.monotonic()
    benchmark.manifest['started_at'] = started.isoformat()
    write_json(benchmark.output / 'run_manifest.json', benchmark.manifest)
    try:
        if detector is not None:
            import torch
            torch.cuda.reset_peak_memory_stats()
        for tick in range(math.ceil(duration / interval)):
            due = monotonic_start + tick * interval
            time.sleep(max(0, due - time.monotonic()))
            scheduled = datetime.fromtimestamp(started.timestamp() + tick * interval, timezone.utc)
            rows = benchmark.plan_tick(tick, scheduled)
            if time.monotonic() >= due + interval:
                benchmark.mark(rows, 'MISSED', 'SCHEDULE_DEADLINE_ELAPSED')
            elif detector is None:
                benchmark.emit_counts(rows)
            else:
                benchmark.emit_images(rows, sources, detector, cache, batch_size)
            print(json.dumps({'run_id': benchmark.run_id, 'tick': tick + 1, 'ticks': math.ceil(duration / interval)}),
                  flush=True)
        time.sleep(max(0, monotonic_start + duration - time.monotonic()))
        deadline = time.monotonic() + drain_timeout
        while True:
            state = benchmark.snapshot()
            if (state['pending_outbox'] == state['pending_raw'] == state['dirty_minutes'] == 0
                    and state['feature_observations'] == state['submitted']):
                break
            if time.monotonic() >= deadline:
                error = 'DRAIN_TIMEOUT'
                break
            time.sleep(min(1, max(0, deadline - time.monotonic())))
    except KeyboardInterrupt:
        error = 'INTERRUPTED'
    except Exception as failure:
        error = type(failure).__name__
    finally:
        monitor.close()
    result = benchmark.report(error or ('MONITOR_ERROR' if monitor.errors else None))
    result.update(elapsed_seconds=time.monotonic() - monotonic_start, monitor_errors=monitor.errors,
                  drain_timeout_seconds=drain_timeout)
    result['drain_seconds'] = max(0, result['elapsed_seconds'] - duration)
    result['accepted_per_elapsed_second'] = result['final']['raw'] / result['elapsed_seconds']
    if detector is not None:
        result['gpu_peak_allocated_bytes'] = torch.cuda.max_memory_allocated()
        result['gpu_peak_reserved_bytes'] = torch.cuda.max_memory_reserved()
    resources, backlog = summarize_samples(benchmark.output)
    for key, field in [('minimum_available_memory_bytes', 'minimum_memory_available_bytes'),
                       ('minimum_free_disk_ratio', 'minimum_free_disk_ratio')]:
        value, target = resources[field], benchmark.manifest.get('thresholds', {}).get(key)
        meets = value >= target if value is not None and target is not None else None
        result['threshold_checks'][key] = {
            'observed': value, 'threshold': target, 'provisional_meets': meets,
            'status': 'NOT_RUN' if meets is None or not benchmark.manifest['thresholds_confirmed']
            else 'PASS' if meets else 'FAIL'}
    if any(check['status'] == 'FAIL' for check in result['threshold_checks'].values()):
        result['status'] = 'FAIL'
    statuses = [check['status'] for check in result['threshold_checks'].values()]
    result['slo_acceptance'] = 'FAIL' if 'FAIL' in statuses else 'NOT_RUN' if 'NOT_RUN' in statuses else 'PASS'
    write_json(benchmark.output / 'resources_summary.json', resources)
    write_json(benchmark.output / 'backlog_summary.json', backlog)
    write_json(benchmark.output / 'correctness.json', result)
    with benchmark.store.connect() as conn:
        conn.execute('UPDATE acceptance_runs SET state=%s,finished_at=clock_timestamp(),manifest=%s WHERE run_id=%s',
                     (result['status'], Jsonb(benchmark.manifest), benchmark.run_id))
    return result
