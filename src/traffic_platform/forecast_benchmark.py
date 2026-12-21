"""Bounded, CPU-only forecast assessment; production data is read-only.

Service replay owns a disposable database whose name must end in ``_test``.
API timings measure reads of saved forecasts, not neural-network inference.
"""

import argparse
import asyncio
import csv
from datetime import datetime, timezone
import gzip
import json
import os
from pathlib import Path
import platform
import re
import resource
import time
from urllib.parse import urlencode, urlsplit, urlunsplit
import uuid

import numpy as np
import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from .contracts import CLASSES, digest
from .forecast_evaluation import KINDS, LEADS, Scoreboard
from .sources import sha256_file
from .training.common import write_json


def distribution(values):
    values = np.asarray(values, dtype=np.float64)
    if not len(values):
        return {'n': 0, 'mean': None, 'p50': None, 'p95': None, 'p99': None, 'max': None}
    if not np.isfinite(values).all():
        raise ValueError('NONFINITE_BENCHMARK_SAMPLE')
    return {'n': len(values), 'mean': float(values.mean()),
            **{f'p{p}': float(np.percentile(values, p)) for p in (50, 95, 99)}, 'max': float(values.max())}


def owned_database_url(source_url, name):
    if not re.fullmatch(r'forecast_bench_[a-f0-9]{24}_test', name):
        raise ValueError('BENCHMARK_DATABASE_OWNERSHIP_GUARD')
    parsed = urlsplit(source_url)
    if parsed.scheme not in ('postgresql', 'postgres') or parsed.path == '/' + name:
        raise ValueError('BENCHMARK_SOURCE_DATABASE_GUARD')
    return urlunsplit(parsed._replace(path='/' + name))


def write_csv(path, rows):
    if not rows:
        return
    with Path(path).open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def utc(clock):
    return datetime.fromtimestamp(clock, timezone.utc).isoformat()


def live_audit(source_url, bundles, output, hours=6):
    """Score immutable forecasts against eligible labels in one repeatable-read snapshot."""
    if not 1 <= hours <= 24:
        raise ValueError('INVALID_LIVE_AUDIT_RANGE')
    nodes = bundles[0].manifest['node_ids']
    detector = bundles[0].manifest['detector_id']
    model_ids = [b.manifest['model_id'] for b in bundles]
    with psycopg.connect(source_url, row_factory=dict_row) as conn:
        conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
        asof = conn.execute('SELECT transaction_timestamp() AS t').fetchone()['t']
        since = max(int(asof.timestamp()) - hours * 3600,
                    max(int(datetime.fromisoformat(b.manifest['binding']['live_start']).timestamp())
                        for b in bundles))
        forecasts = conn.execute(
            "SELECT deployment_id,model_id,origin,issued_at,result->'node_ids' AS nodes,"
            "result->'counts'->14 AS p15,result->'counts'->29 AS p30,result->'counts'->59 AS p60,"
            "result->'quality' AS quality FROM forecasts "
            "WHERE lane='live' AND detector_id=%s AND model_id=ANY(%s) AND origin>=%s "
            "AND origin<=%s ORDER BY origin,model_id", (detector, model_ids, since, int(asof.timestamp()))).fetchall()
        features = conn.execute(
            "SELECT camera_id,minute_end,counts,eligible,revision,updated_at FROM minute_features "
            "WHERE lane='live' AND detector_id=%s AND camera_id=ANY(%s) AND minute_end>=%s "
            "AND minute_end<=%s ORDER BY minute_end,camera_id",
            (detector, nodes, since, int(asof.timestamp()))).fetchall()
        capture_to_count = conn.execute(
            "SELECT extract(epoch FROM created_at-captured_at) AS seconds FROM count_events "
            "WHERE lane='live' AND detector_id=%s AND captured_at>=%s AND created_at<=%s",
            (detector, datetime.fromtimestamp(since, timezone.utc), asof)).fetchall()
        pipeline = conn.execute(
            "SELECT (SELECT max(captured_at) FROM image_records WHERE lane='live') AS latest_image,"
            "(SELECT max(captured_at) FROM image_count_records WHERE lane='live' AND payload->>'detector_id'=%s) AS latest_count_capture,"
            "(SELECT max(minute_end) FROM minute_features WHERE lane='live' AND detector_id=%s) AS latest_minute,"
            "(SELECT max(origin) FROM forecasts WHERE lane='live' AND model_id=ANY(%s)) AS latest_forecast",
            (detector, detector, model_ids)).fetchone()
    labels = {(r['minute_end'], r['camera_id']): r for r in features}
    accumulators = {b.manifest['model_id']: (Scoreboard(nodes), Scoreboard(nodes)) for b in bundles}
    by_id = {b.manifest['model_id']: b for b in bundles}
    deadline = {key: {str(h): {'matured_forecasts': 0, 'issued_after_target': 0, 'available_lead_minutes': []}
                     for h in LEADS} for key in accumulators}
    payload = []
    for row in forecasts:
        if row['nodes'] != nodes:
            raise ValueError('LIVE_EVALUATION_NODE_ORDER_MISMATCH')
        p = np.zeros((1, 60, len(nodes), 4))
        y = np.full(p.shape, np.nan)
        mask = np.zeros(p.shape, bool)
        ontime = np.zeros(p.shape, bool)
        selected = {}
        for h in LEADS:
            target = row['origin'] + h * 60
            p[0, h - 1] = row['p' + str(h)]
            available = (target - row['issued_at'].timestamp()) / 60
            if target <= asof.timestamp():
                record = deadline[row['model_id']][str(h)]
                record['matured_forecasts'] += 1
                record['issued_after_target'] += int(available <= 0)
                record['available_lead_minutes'].append(available)
                for j, node in enumerate(nodes):
                    label = labels.get((target, node))
                    if label and label['eligible'] and label['counts'] is not None:
                        y[0, h - 1, j] = label['counts']
                        mask[0, h - 1, j] = True
                        ontime[0, h - 1, j] = available > 0
            selected[str(h)] = {'target': target, 'prediction': p[0, h - 1].tolist(),
                                'truth': [[float(v) for v in a] if good else None
                                          for a, good in zip(y[0, h - 1], mask[0, h - 1, :, 0])],
                                'available_lead_minutes': available}
        accumulators[row['model_id']][0].update(p, y, mask)
        accumulators[row['model_id']][1].update(p, y, ontime)
        payload.append({'model_id': row['model_id'], 'origin': row['origin'],
                        'issued_at': row['issued_at'].isoformat(), 'selected': selected})
    # Raw label/prediction evidence stays on the VPS; cloud copy must be encrypted.
    snapshot = Path(output) / 'live-evaluation-snapshot.jsonl.gz'
    with gzip.open(snapshot, 'wt') as stream:
        stream.write(json.dumps({'as_of': asof.isoformat(), 'node_ids': nodes, 'class_order': CLASSES,
                                 'label_revisions': [{**r, 'updated_at': r['updated_at'].isoformat()}
                                                     for r in features]}) + '\n')
        for row in payload:
            stream.write(json.dumps(row, allow_nan=False) + '\n')
    models = {}
    for model_id, (all_scores, timely) in accumulators.items():
        deadlines = deadline[model_id]
        for record in deadlines.values():
            record['issued_after_target_fraction'] = (record['issued_after_target'] / record['matured_forecasts']
                                                       if record['matured_forecasts'] else None)
            record['available_lead_minutes'] = distribution(record['available_lead_minutes'])
            record['possible_camera_targets'] = record['matured_forecasts'] * len(nodes)
        models[by_id[model_id].manifest['kind']] = {
            'model_id': model_id, 'all_matured': all_scores.result(), 'issued_before_target': timely.result(),
            'deadlines': deadlines}
    def clock_value(value):
        return value.timestamp() if isinstance(value, datetime) else value
    result = {'as_of': asof.isoformat(), 'since': utc(since), 'models': models,
              'snapshot_sha256': sha256_file(snapshot), 'forecast_records': len(forecasts),
              'pipeline_utc': {key: utc(clock_value(v)) if v is not None else None for key, v in pipeline.items()},
              'pipeline_age_seconds': {key: asof.timestamp() - clock_value(v) if v is not None else None
                                       for key, v in pipeline.items()},
              'capture_to_count_received_seconds': distribution([float(r['seconds']) for r in capture_to_count]),
              'origin_to_issued_seconds': distribution([r['issued_at'].timestamp() - r['origin'] for r in forecasts]),
              'minute_end_to_latest_revision_seconds': distribution(
                  [r['updated_at'].timestamp() - r['minute_end'] for r in features]),
              'eligible_label_rows': sum(r['eligible'] and r['counts'] is not None for r in features),
              'label_rows': len(features),
              'protocol': 'Read-only repeatable-read snapshot; original immutable forecasts; latest eligible '
                          'YOLO minute labels as of snapshot; no imputed labels, no human ground truth. '
                          'Timely subset requires issued_at strictly before target time. '
                          'issued_at is transaction-start timestamp, not measured commit completion. '
                          'updated_at is latest revision time, not first materialization time.'}
    write_json(Path(output) / 'live-evaluation.json', result)
    return result


def cpu_benchmark(bundles, output, samples=100):
    rows, summaries = [], {}
    for bundle in bundles:
        kind = bundle.manifest['kind']
        window, quality = bundle.bootstrap['window'], bundle.bootstrap['quality']
        first = time.perf_counter()
        prediction, _, _ = bundle.predict(window, quality, origin=bundle.bootstrap['clock'])
        first = (time.perf_counter() - first) * 1000
        if prediction.shape != (60, len(bundle.manifest['node_ids']), 4):
            raise ValueError('BENCHMARK_NOT_FULL_GRAPH_AND_HORIZON')
        for _ in range(10):
            bundle.predict(window, quality, origin=bundle.bootstrap['clock'])
        for i in range(samples):
            began = time.perf_counter()
            bundle.predict(window, quality, origin=bundle.bootstrap['clock'])
            rows.append({'model': kind, 'sample': i, 'milliseconds': (time.perf_counter() - began) * 1000})
        summaries[kind] = {'warm': distribution([r['milliseconds'] for r in rows if r['model'] == kind]),
                           'first_prediction_ms': first, 'shape': [1, 4, 60, len(bundle.manifest['node_ids'])],
                           'output_shape': list(prediction.shape), 'warmup_predictions': 10}
        print(json.dumps({'phase': 'cpu_predict_complete', 'model': kind, **summaries[kind]['warm']}), flush=True)
    write_csv(Path(output) / 'cpu-prediction-samples.csv', rows)
    write_json(Path(output) / 'cpu-prediction.json', summaries)
    return summaries


def service_benchmark(source_url, bundles, output, samples=50):
    from .forecast import run_once
    from .settings import Settings
    from .store import SCHEMA, Store
    name = 'forecast_bench_' + uuid.uuid4().hex[:24] + '_test'
    target_url = owned_database_url(source_url, name)
    detector, nodes = bundles[0].manifest['detector_id'], bundles[0].manifest['node_ids']
    bootstrap = max(b.manifest['bootstrap_clock'] for b in bundles)
    created = False
    records, first_calls, cycles = [], {}, []
    result = None
    try:
        with psycopg.connect(source_url, autocommit=True) as owner:
            owner.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(name)))
            created = True
        with psycopg.connect(source_url, row_factory=dict_row) as source:
            source.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
            source_rows = source.execute(
                "SELECT * FROM minute_features WHERE lane='live' AND detector_id=%s AND camera_id=ANY(%s) "
                'AND minute_end>%s ORDER BY minute_end,camera_id', (detector, nodes, bootstrap)).fetchall()
        snapshot = Path(output) / 'service-source-snapshot.jsonl.gz'
        with gzip.open(snapshot, 'wt') as stream:
            for row in source_rows:
                stream.write(json.dumps({**row, 'updated_at': row['updated_at'].isoformat()}, allow_nan=False) + '\n')
        origins = sorted({r['minute_end'] for r in source_rows})
        if len(origins) < samples + 6:
            raise ValueError('NOT_ENOUGH_DISTINCT_REAL_MINUTES_FOR_SERVICE_BENCHMARK')
        chosen = origins[-(samples + 6):]
        store = Store(target_url)
        with store.connect() as conn:
            conn.execute(SCHEMA)
            for r in source_rows:
                conn.execute('INSERT INTO minute_features(lane,camera_id,detector_id,minute_end,revision,counts,'
                             'valid_images,error_images,span_seconds,eligible,archived,updated_at) '
                             'VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,false,%s)',
                             tuple(r[k] for k in ('lane', 'camera_id', 'detector_id', 'minute_end', 'revision',
                                                   'counts', 'valid_images', 'error_images', 'span_seconds',
                                                   'eligible', 'updated_at')))
        settings = Settings(database_url=target_url, lane='live', finalize_delay_seconds=90,
                            lake_dir=str(Path(output) / 'service-inputs'))
        for index, origin in enumerate(chosen):
            cycle_start = time.perf_counter()
            for bundle in bundles:
                began = time.perf_counter()
                result = run_once(store, settings, bundle, now=origin + 90)
                milliseconds = (time.perf_counter() - began) * 1000
                if result['state'] != 'forecast' or result['origin'] != origin:
                    raise ValueError('SERVICE_BENCHMARK_REQUIRES_DISTINCT_NONCACHED_REAL_FORECASTS')
                kind = bundle.manifest['kind']
                if index == 0:
                    first_calls[kind] = milliseconds
                elif index >= 6:
                    records.append({'model': kind, 'origin': origin, 'sample': index - 6,
                                    'state': result['state'], 'milliseconds': milliseconds})
            if index >= 6:
                cycles.append((time.perf_counter() - cycle_start) * 1000)
            if index % 10 == 0:
                print(json.dumps({'phase': 'service_replay', 'origins_done': index + 1,
                                  'origins_total': len(chosen)}), flush=True)
        with store.connect() as conn:
            saved_count = conn.execute('SELECT count(*) AS n FROM forecasts').fetchone()['n']
        expected = len(chosen) * len(bundles)
        if saved_count != expected or len(records) != samples * len(bundles):
            raise ValueError('SERVICE_BENCHMARK_MISSING_PERSISTED_FORECASTS')
        result = {'models': {b.manifest['kind']: distribution([r['milliseconds'] for r in records
                                                              if r['model'] == b.manifest['kind']]) for b in bundles},
                  'first_causal_reconstruction_ms': first_calls, 'all_three_cycle_ms': distribution(cycles),
                  'source_feature_rows': len(source_rows), 'distinct_origins': len(chosen),
                  'source_snapshot_sha256': sha256_file(snapshot),
                  'persisted_forecasts': saved_count, 'measured_origins': samples,
                  'first_origin': utc(chosen[0]), 'last_origin': utc(chosen[-1]),
                  'cold_and_warmup_origins_excluded': 6,
                  'protocol': 'Actual run_once, full 28-node graph x 60 leads, DB read + causal preprocessing '
                              '+ Bundle.predict + input archive + forecast/state insert and transaction commit. '
                              'Frozen production minute rows replayed in an owned disposable _test database. '
                              'Every measured call must create a distinct forecast; no cache-hit timings.'}
        write_csv(Path(output) / 'service-replay-samples.csv', records)
        return result
    finally:
        if created:
            # Exact name generated in this invocation; never derive a deletion target from user input.
            owned_database_url(source_url, name)
            with psycopg.connect(source_url, autocommit=True) as owner:
                owner.execute(sql.SQL('DROP DATABASE {}').format(sql.Identifier(name)))
            if result is not None:
                result['owned_test_database_removed'] = True
                write_json(Path(output) / 'service-replay.json', result)


async def api_benchmark(base, token, deployment, camera, output, public=False, requests=120):
    import http.client
    import ssl
    all_rows, scenarios = [], []
    measured_started_at = datetime.now(timezone.utc).isoformat()
    parsed = urlsplit(base)
    if parsed.scheme not in ('http', 'https') or not parsed.hostname or parsed.query or parsed.fragment:
        raise ValueError('INVALID_API_BENCHMARK_BASE')
    def connection():
        if parsed.scheme == 'https':
            return http.client.HTTPSConnection(parsed.hostname, parsed.port, timeout=20,
                                                context=ssl.create_default_context())
        return http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=20)
    def request(client, path):
        client.request('GET', path, headers={'Authorization': 'Bearer ' + token})
        reply = client.getresponse()
        return reply.status, len(reply.read())
    for profile in ('one_camera_h15', 'whole_graph_h60'):
        for concurrency in ((1, 4) if public else (1, 4, 8)):
            rate = min(10 if public else 20, concurrency * 5)
            params = {'deployment_id': deployment}
            if profile == 'one_camera_h15':
                params.update(camera_id=camera, horizon=15)
            path = parsed.path.rstrip('/') + '/forecasts/latest?' + urlencode(params)
            clients = [connection() for _ in range(concurrency)]
            available = asyncio.Queue()
            try:
                began = time.perf_counter()
                for client in clients:
                    status, _ = await asyncio.to_thread(request, client, path)
                    if status != 200:
                        raise RuntimeError('BENCHMARK_WARMUP_HTTP_' + str(status))
                    available.put_nowait(client)
                cold_ms = (time.perf_counter() - began) * 1000
                started = time.perf_counter()
                rows = []
                async def one(index):
                    due = started + index / rate
                    await asyncio.sleep(max(0, due - time.perf_counter()))
                    client = await available.get()
                    try:
                        actual = time.perf_counter()
                        status, size, error = None, 0, None
                        try:
                            status, size = await asyncio.to_thread(request, client, path)
                            if status != 200:
                                error = 'HTTP_' + str(status)
                        except (OSError, http.client.HTTPException) as exc:
                            error = type(exc).__name__
                        finished = time.perf_counter()
                        rows.append({'scope': 'public_tls' if public else 'vps_loopback', 'profile': profile,
                                     'concurrency': concurrency, 'offered_rps': rate, 'sample': index,
                                     'http_ms': (finished - actual) * 1000, 'queue_ms': (actual - due) * 1000,
                                     'end_to_end_ms': (finished - due) * 1000, 'status': status,
                                     'bytes': size, 'error': error})
                    finally:
                        available.put_nowait(client)
                await asyncio.gather(*(one(i) for i in range(requests)))
                duration = time.perf_counter() - started
                errors = sum(r['error'] is not None for r in rows)
                scenarios.append({'profile': profile, 'concurrency': concurrency, 'offered_rps': rate,
                                  'completed_rps': len(rows) / duration, 'samples': len(rows), 'errors': errors,
                                  'http_ms': distribution([r['http_ms'] for r in rows if not r['error']]),
                                  'queue_ms': distribution([r['queue_ms'] for r in rows]),
                                  'end_to_end_ms': distribution([r['end_to_end_ms'] for r in rows]),
                                  'connections_warmup_ms': cold_ms, 'mean_bytes': float(np.mean([r['bytes'] for r in rows]))})
                all_rows.extend(rows)
                print(json.dumps({'phase': 'api_benchmark', 'profile': profile,
                                  'concurrency': concurrency, 'errors': errors}), flush=True)
            finally:
                for client in clients:
                    client.close()
    label = 'public-api' if public else 'local-api'
    write_csv(Path(output) / (label + '-samples.csv'), all_rows)
    result = {'scope': label, 'scenarios': scenarios, 'base': base, 'deployment_id': deployment,
              'measured_started_at': measured_started_at, 'completed_at': datetime.now(timezone.utc).isoformat(),
              'protocol': 'Authenticated GET reads of saved forecasts; HTTP/1.1 keepalive, bounded offered load, '
                          'TLS certificate verified; first connection excluded from warm samples. '
                          'This measures API serving, not model inference or maximum capacity.'}
    write_json(Path(output) / (label + '.json'), result)
    return result


def main():
    import torch
    from .bundles import Bundle
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True)
    parser.add_argument('--bundles', default='/artifacts/live-28-20261220')
    parser.add_argument('--samples', type=int, default=100)
    parser.add_argument('--service-samples', type=int, default=50)
    parser.add_argument('--api-requests', type=int, default=120)
    parser.add_argument('--api-base', default='http://127.0.0.1:28000')
    args = parser.parse_args()
    if not 10 <= args.samples <= 1000 or not 10 <= args.service_samples <= 100 or not 20 <= args.api_requests <= 200:
        raise ValueError('INVALID_BENCHMARK_LOAD_BUDGET')
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=False)
    torch.set_num_threads(1)
    torch.set_num_interop_threads(1)
    bundles, loads = [], {}
    for kind in KINDS:
        began = time.perf_counter()
        bundle = Bundle(Path(args.bundles) / kind)
        if bundle.manifest['fixture'] or len(bundle.manifest['node_ids']) != 28:
            raise ValueError('BENCHMARK_REQUIRES_REAL_28_CAMERA_BUNDLES')
        bundles.append(bundle)
        loads[kind] = (time.perf_counter() - began) * 1000
    source_url = os.environ['DATABASE_URL']
    report = {'started_at': datetime.now(timezone.utc).isoformat(), 'threads': 1, 'device': 'cpu',
              'python': platform.python_version(), 'torch': torch.__version__, 'load_bundle_ms': loads,
              'model_ids': {b.manifest['kind']: b.manifest['model_id'] for b in bundles},
              'benchmark_source_sha256': sha256_file(Path(__file__))}
    live = live_audit(source_url, bundles, output)
    report['live_snapshot_forecasts'] = live['forecast_records']
    report['cpu'] = cpu_benchmark(bundles, output, args.samples)
    report['service'] = service_benchmark(source_url, bundles, output, args.service_samples)
    deployment = digest(['live', bundles[-1].manifest['model_id'], bundles[-1].manifest['detector_id']])
    report['api'] = asyncio.run(api_benchmark(args.api_base, os.environ['API_TOKEN'], deployment,
                                            bundles[0].manifest['node_ids'][0], output,
                                            requests=args.api_requests))
    report['peak_rss_kib'] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    report['completed_at'] = datetime.now(timezone.utc).isoformat()
    report['complete'] = True
    write_json(output / 'vps-benchmark.json', report)
    print(json.dumps({'phase': 'vps_complete', 'output': str(output)}), flush=True)


if __name__ == '__main__':
    main()
