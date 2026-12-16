"""Read-only reconciliation of indexed images, inference results and committed Silver/Gold."""

from collections import defaultdict
from datetime import datetime, timezone
from dataclasses import replace
from contextlib import ExitStack
import json
import math
import tempfile
from pathlib import Path
from psycopg.types.json import Jsonb

from .contracts import CLASSES, CountEvent, digest, minute_end, utc
from .lake_receipts import MINUTE_DATASETS, source_key
from .lake_service import Lake


def cohort_nodes(path):
    value = json.loads(Path(path).read_text())
    identity = value.pop('cohort_id')
    nodes = value['node_ids']
    if digest(value) != identity or len(set(nodes)) != len(nodes) or value['camera_count'] != len(nodes):
        raise ValueError('INVALID_LIVE_COUNTS_COHORT')
    return nodes


def minute_oracle(events):
    grouped = defaultdict(list)
    for event in events:
        grouped[(event.camera_id, event.detector_id, minute_end(event.captured_at))].append(event)
    result = {}
    for key, values in grouped.items():
        valid = [event for event in values if event.status == 'ok']
        span = ((max(event.captured_at for event in valid) - min(event.captured_at for event in valid)).total_seconds()
                if valid else 0.0)
        errors = len(values) - len(valid)
        result[key] = {'camera_id': key[0], 'detector_id': key[1], 'minute_end': key[2],
                       'revision': len(values), 'valid_images': len(valid), 'error_images': errors,
                       'span_seconds': span, 'eligible': len(valid) >= 2 and span >= 10 and errors == 0,
                       'counts': [sum(event.counts[i] for event in valid) / len(valid) for i in range(4)]
                       if valid else None, 'missing': not valid}
    return result


def minute_matches(actual, expected, gold=False):
    for key in ('revision', 'valid_images', 'error_images', 'eligible'):
        if actual[key] != expected[key]:
            return False
    if gold and actual['missing'] != expected['missing']:
        return False
    if not math.isclose(actual['span_seconds'], expected['span_seconds'], abs_tol=1e-6):
        return False
    if expected['counts'] is None:
        return actual['counts'] is None
    return actual['counts'] is not None and len(actual['counts']) == 4 and all(
        math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-6) for a, b in zip(actual['counts'], expected['counts']))


def gpu_evidence(report, detector_id, nodes=None):
    if not report:
        return False
    identity = report.get('identity', {})
    return (report.get('detector_id') == detector_id == digest(identity)
            and report.get('gpu_available') is True and report.get('device') == 'cuda:0'
            and report.get('backend') == 'ultralytics-yolo' and identity.get('class_order') == CLASSES
            and report.get('historical_detector_id_reused') is False
            and (nodes is None or set(report.get('cohort_camera_ids') or []) == set(nodes))
            and identity.get('precision') == 'fp32' and identity.get('identity_schema_version') == 2
            and bool(identity.get('config', {}).get('weights_sha256'))
            and bool(identity.get('config', {}).get('roi_sha256')))


def verified_receipts(conn, bucket, dataset, lane, rows):
    sources = [{'source_key': source_key(dataset, row),
                'revision': row['revision'] if dataset in MINUTE_DATASETS else 0} for row in rows]
    return conn.execute("SELECT count(*) AS n FROM jsonb_to_recordset(%s::jsonb) "
                        "AS s(source_key jsonb,revision bigint) WHERE EXISTS("
                        "SELECT 1 FROM lake_receipts r JOIN lake_commits k ON k.commit_id=r.commit_id "
                        "WHERE r.bucket_uri=%s AND r.dataset=%s AND r.lane=%s AND r.source_key=s.source_key "
                        "AND r.revision=s.revision AND k.state='COMMITTED' AND k.bucket_uri=r.bucket_uri "
                        "AND k.dataset=r.dataset AND k.lane=r.lane)",
                        (Jsonb(sources), bucket, dataset, lane)).fetchone()['n']


def check(store, settings, detector_id, start, stop, nodes, detector_report=None, verify_remote=False,
          backend=None, max_images=10000):
    start, stop = utc(start), utc(stop)
    begin, end = int(start.timestamp()), int(stop.timestamp())
    if (start >= stop or start.microsecond or stop.microsecond or begin % 60 or end % 60
            or end - begin > 6 * 3600 or stop > datetime.now(timezone.utc)):
        raise ValueError('LIVE_COUNTS_WINDOW_REQUIRES_PAST_ALIGNED_UTC_MINUTES_MAX_6H')
    with store.connect() as conn:
        conn.execute('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY')
        size = conn.execute('SELECT count(*) AS n FROM image_records WHERE lane=%s AND camera_id=ANY(%s) '
                            'AND captured_at>=%s AND captured_at<%s', (settings.lane, nodes, start, stop)).fetchone()['n']
        if size > max_images:
            raise ValueError('LIVE_COUNTS_WINDOW_TOO_LARGE')
        images = conn.execute('SELECT image_id,camera_id,captured_at,bronze_commit_id FROM image_records '
                              'WHERE lane=%s AND camera_id=ANY(%s) AND captured_at>=%s AND captured_at<%s',
                              (settings.lane, nodes, start, stop)).fetchall()
        records = conn.execute("SELECT payload,silver_commit_id FROM image_count_records WHERE lane=%s "
                               "AND camera_id=ANY(%s) AND captured_at>=%s AND captured_at<%s "
                               "AND payload->>'detector_id'=%s", (settings.lane, nodes, start, stop, detector_id)).fetchall()
        events = [CountEvent.model_validate(row['payload']) for row in records]
        expected = minute_oracle(events)
        minutes = conn.execute('SELECT * FROM minute_features WHERE lane=%s AND detector_id=%s '
                               'AND camera_id=ANY(%s) AND minute_end>%s AND minute_end<=%s',
                               (settings.lane, detector_id, nodes, begin, end)).fetchall()
        dirty = conn.execute('SELECT count(*) AS n FROM dirty_minutes WHERE lane=%s AND detector_id=%s '
                             'AND camera_id=ANY(%s) AND minute_end>%s AND minute_end<=%s',
                             (settings.lane, detector_id, nodes, begin, end)).fetchone()['n']
        silver_receipts = verified_receipts(conn, settings.lake_bucket_uri, 'counts', settings.lane,
                                            [{'event_id': event.event_id} for event in events])
        gold_receipts = verified_receipts(conn, settings.lake_bucket_uri, 'minute_series_v1', settings.lane,
                                          expected.values())
        bronze_receipts = verified_receipts(conn, settings.lake_bucket_uri, 'image_manifests', settings.lane, images)
    image_by_id = {row['image_id']: row for row in images}
    count_by_image = {event.image_id: event for event in events}
    identities_match = (set(image_by_id) == set(count_by_image) and all(
        event.detector_id == detector_id and event.camera_id == image_by_id[event.image_id]['camera_id']
        and event.captured_at == image_by_id[event.image_id]['captured_at'] for event in events))
    minute_by_key = {(row['camera_id'], row['detector_id'], row['minute_end']): row for row in minutes}
    minute_parity = set(minute_by_key) == set(expected) and all(
        minute_matches(minute_by_key[key], value) for key, value in expected.items())
    published = bool(events and expected) and (silver_receipts == len(events)
                    and gold_receipts == len(expected) and all(row['silver_commit_id'] for row in records)
                    and bronze_receipts == len(images) and all(row['bronze_commit_id'] for row in images))
    result = {'scope': 'registered cohort images in [start,stop); not offered-slot camera coverage',
              'lane': settings.lane, 'detector_id': detector_id, 'start': start.isoformat(), 'stop': stop.isoformat(),
              'images': len(images), 'counts': len(events), 'ok_counts': sum(e.status == 'ok' for e in events),
              'error_counts': sum(e.status == 'error' for e in events), 'minutes': len(expected),
              'dirty_minutes': dirty, 'image_count_identity_parity': bool(images) and identities_match,
              'spark_minute_parity': bool(expected) and minute_parity,
              'bronze_receipts': bronze_receipts, 'silver_receipts': silver_receipts, 'gold_receipts': gold_receipts,
              'publication_receipts_verified': published,
              'missing_count_image_ids': sorted(set(image_by_id) - set(count_by_image))[:100],
              'coverage': {'cohort_cameras': len(nodes), 'observed_cameras': len({row['camera_id'] for row in images}),
                           'missing_camera_ids': sorted(set(nodes) - {row['camera_id'] for row in images})},
              'gpu_evidence_verified': gpu_evidence(detector_report, detector_id, nodes),
              'remote_readback': {'state': 'NOT_RUN'}, 'passed': False}
    if verify_remote:
        try:
            # A clean cache makes --readback verify remote bytes even if an older local copy is valid.
            with ExitStack() as stack:
                directory = stack.enter_context(tempfile.TemporaryDirectory(prefix='traffic-live-readback-'))
                lake = Lake(store, replace(settings, lake_dir=directory), backend)
                pins = {dataset: lake.select_snapshot(dataset)[0] for dataset in ('counts', 'minute_series_v1')}
                if not all(pins.values()):
                    raise ValueError('LIVE_COUNTS_COMMITTED_HEADS_REQUIRED')
                silver = lake.read('counts', pins['counts'], start=begin, stop=end, cameras=nodes)
                silver = [row for row in silver if row['detector_id'] == detector_id]
                gold = lake.read('minute_series_v1', pins['minute_series_v1'], start=begin + 60, stop=end + 1,
                                 cameras=nodes)
                gold = [row for row in gold if row['detector_id'] == detector_id]
            by_event = {row['event_id']: row for row in silver}
            silver_ok = set(by_event) == {event.event_id for event in events} and all(
                CountEvent.model_validate(json.loads(by_event[event.event_id]['payload'])) == event
                and by_event[event.event_id]['counts'] == (list(event.counts) if event.counts is not None else None)
                and by_event[event.event_id]['status'] == event.status
                and by_event[event.event_id]['image_id'] == event.image_id
                and by_event[event.event_id]['error'] == event.error
                and by_event[event.event_id]['lane'] == settings.lane
                and by_event[event.event_id]['minute_end'] == minute_end(event.captured_at)
                and by_event[event.event_id]['camera_id'] == event.camera_id
                and by_event[event.event_id]['captured_at'] == event.captured_at for event in events)
            by_minute = {(row['camera_id'], row['detector_id'], row['minute_end']): row for row in gold}
            gold_ok = set(by_minute) == set(expected) and all(
                by_minute[key]['lane'] == settings.lane and minute_matches(by_minute[key], value, gold=True)
                for key, value in expected.items())
            result['remote_readback'] = {'state': 'PASS' if events and expected and silver_ok and gold_ok else 'FAIL',
                                          'cache': 'fresh', 'commits': pins,
                                          'silver_rows': len(silver), 'gold_rows': len(gold),
                                          'silver_parity': silver_ok, 'gold_parity': gold_ok}
        except Exception as error:
            result['remote_readback'] = {'state': 'ERROR', 'error_type': type(error).__name__}
    result['processing_passed'] = (result['image_count_identity_parity'] and result['spark_minute_parity']
                                   and dirty == 0 and published and result['remote_readback']['state'] == 'PASS')
    result['passed'] = result['processing_passed'] and result['gpu_evidence_verified'] and result['ok_counts'] > 0
    return result
