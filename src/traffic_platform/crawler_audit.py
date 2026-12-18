"""Read-only coverage of every offered camera slot, including downtime and errors."""
import argparse
from collections import Counter
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import sqlite3
import time

from .backup_bundle import save_json
from .contracts import utc


def slots(start, stop, interval):
    return max(0, math.ceil(stop / interval) - math.ceil(start / interval))


def distribution(values):
    values = sorted(values)
    def percentile(q):
        if not values:
            return None
        position = (len(values) - 1) * q
        a, b = math.floor(position), math.ceil(position)
        return round(values[a] + (values[b] - values[a]) * (position - a), 3)
    return {'samples': len(values), 'p50': percentile(.5), 'p95': percentile(.95),
            'p99': percentile(.99), 'max': max(values) if values else None}


def load_policy(path):
    policy = json.loads(Path(path).read_text())
    nodes = policy['node_ids']
    if (policy['schema_version'] != 1 or len(nodes) != 28 or len(set(nodes)) != 28
            or policy['capture_interval_seconds'] != 13 or policy['window_seconds'] != 86400
            or policy['metric'] != 'accepted_images/expected_slots'
            or not 0 <= policy['min_overall_coverage'] <= 1
            or not 0 <= policy['min_camera_coverage'] <= 1
            or not 0 <= policy['settlement_delay_seconds'] <= 600):
        raise ValueError('INVALID_28_CAMERA_COVERAGE_POLICY')
    return policy


def assess(report, policy):
    """Evaluate the approved whole-cohort SLO; unavailable cameras keep their denominator."""
    if (report['collector_id'] != policy['collector_id']
            or report['capture_interval_seconds'] != policy['capture_interval_seconds']
            or [row['camera_id'] for row in report['cameras']] != policy['node_ids']):
        raise ValueError('COVERAGE_POLICY_COLLECTOR_SCOPE_MISMATCH')
    limitations = list(report['limitations'])
    if report['window_seconds'] < policy['window_seconds']:
        limitations.append('COVERAGE_REQUIRES_FULL_24_HOURS')
    denominator = report['totals']['expected_slots']
    overall = report['totals']['accepted_images'] / denominator if denominator else None
    violations = [{'camera_id': row['camera_id'], 'coverage': row['accepted_coverage'],
                   'required': policy['min_camera_coverage']} for row in report['cameras']
                  if row['accepted_coverage'] is None or row['accepted_coverage'] < policy['min_camera_coverage']]
    reasons = []
    if overall is None or overall < policy['min_overall_coverage']:
        reasons.append('TOTAL_ACK_COVERAGE_BELOW_THRESHOLD')
    if violations:
        reasons.append('CAMERA_ACK_COVERAGE_BELOW_THRESHOLD')
    report['accepted_coverage'] = overall
    report['unavailable_cameras'] = [row['camera_id'] for row in report['cameras'] if not row['captured_images']]
    report['acceptance'] = {'state': 'NOT_EVALUATED' if limitations else 'FAIL' if reasons else 'PASS',
        'metric': policy['metric'], 'min_overall_coverage': policy['min_overall_coverage'],
        'min_camera_coverage': policy['min_camera_coverage'], 'violations': violations,
        'reasons': reasons, 'limitations': limitations,
        'note': 'All 28 cameras and downtime remain in the denominator; no missing-image zero fill.'}
    return report


def audit(directory, start, stop, *, now=None, min_capture_coverage=None):
    start, stop = utc(start).timestamp(), utc(stop).timestamp()
    now = time.time() if now is None else now
    if start >= stop or stop > now or stop - start > 7 * 86400:
        raise ValueError('COVERAGE_REQUIRES_PAST_WINDOW_MAX_7_DAYS')
    if min_capture_coverage is not None and not 0 <= min_capture_coverage <= 1:
        raise ValueError('COVERAGE_THRESHOLD_INVALID')
    path = Path(directory).resolve() / 'ledger.sqlite3'
    with sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=30) as conn:
        conn.row_factory = sqlite3.Row
        conn.execute('BEGIN')
        settings = conn.execute('SELECT config,next_slot FROM settings WHERE id=1').fetchone()
        config = json.loads(settings['config'])
        nodes, interval = config['node_ids'], config['capture_interval_seconds']
        first = conn.execute('SELECT min(slot) FROM slots').fetchone()[0]
        grouped = conn.execute('SELECT camera_id,state,count(*) AS n FROM slots WHERE slot>=? AND slot<? '
                               'GROUP BY camera_id,state', (start, stop)).fetchall()
        states = {node: Counter() for node in nodes}
        unexpected = set()
        for row in grouped:
            if row['camera_id'] not in states:
                unexpected.add(row['camera_id'])
            else:
                states[row['camera_id']][row['state']] = row['n']
        latency = {'slot_to_upload_seconds': [], 'slot_to_ack_seconds': []}
        negative = 0
        for row in conn.execute('SELECT slot,uploaded_at,accepted_at FROM slots WHERE slot>=? AND slot<?',
                                (start, stop)):
            for field, target in [('uploaded_at', 'slot_to_upload_seconds'), ('accepted_at', 'slot_to_ack_seconds')]:
                if row[field] is not None:
                    value = row[field] - row['slot']
                    if value < 0:
                        negative += 1
                    else:
                        latency[target].append(value)
        pending = [dict(row) for row in conn.execute("SELECT state,count(*) AS images,min(slot) AS oldest_slot "
            "FROM slots WHERE state IN ('writing','captured','uploaded','quarantined') GROUP BY state")]
        gaps = [dict(row) for row in conn.execute('SELECT * FROM gaps WHERE start_slot<? AND end_slot>?',
                                                 (stop, start))]
        errors = [dict(row) for row in conn.execute('SELECT state,error,count(*) AS images FROM slots '
            'WHERE slot>=? AND slot<? AND error IS NOT NULL GROUP BY state,error', (start, stop))]
    per_camera, totals = [], Counter()
    expected = slots(start, stop, interval)
    for node in nodes:
        counts = states[node]
        captured = sum(counts[s] for s in ('captured', 'uploaded', 'accepted', 'quarantined'))
        recorded = sum(counts.values())
        row = {'camera_id': node, 'expected_slots': expected, 'recorded_slots': recorded,
               'unrecorded_slots': max(0, expected - recorded), 'captured_images': captured,
               'accepted_images': counts['accepted'], 'unchanged_slots': counts['unchanged'],
               'capture_coverage': captured / expected if expected else None,
               'accepted_coverage': counts['accepted'] / expected if expected else None,
               'states': dict(counts)}
        per_camera.append(row)
        totals.update({key: row[key] for key in ('expected_slots', 'recorded_slots', 'unrecorded_slots',
                                                'captured_images', 'accepted_images', 'unchanged_slots')})
    coverage = totals['captured_images'] / totals['expected_slots'] if totals['expected_slots'] else None
    retained = first is not None and first <= math.ceil(start / interval) * interval
    duration = stop - start
    reasons = []
    if not retained:
        reasons.append('WINDOW_PRECEDES_RETAINED_LEDGER_OR_COLLECTOR_START')
    if unexpected:
        reasons.append('UNEXPECTED_CAMERA_IDS')
    if negative:
        reasons.append('NEGATIVE_CLOCK_LATENCIES')
    assessed = min_capture_coverage is not None and retained and not unexpected and not negative
    return {'schema_version': 1, 'scope': 'crawler offered slots, not counts/GPU/forecast E2E',
            'collector_id': config['collector_id'], 'cohort_id': config['cohort_id'], 'camera_count': len(nodes),
            'start': datetime.fromtimestamp(start, timezone.utc).isoformat(),
            'stop': datetime.fromtimestamp(stop, timezone.utc).isoformat(), 'window_seconds': duration,
            'capture_interval_seconds': interval, 'retained_window_verified': retained,
            'long_run_window_observed': duration >= 86400 and retained,
            'totals': dict(totals), 'capture_coverage': coverage, 'cameras': per_camera,
            'latency': {key: distribution(values) for key, values in latency.items()},
            'negative_clock_latencies': negative, 'pending': pending, 'errors': errors,
            'downtime': gaps, 'unexpected_camera_ids': sorted(unexpected), 'limitations': reasons,
            'acceptance': {'state': ('PASS' if coverage >= min_capture_coverage else 'FAIL') if assessed
                           else 'NOT_EVALUATED', 'min_capture_coverage': min_capture_coverage,
                           'note': '24h observations alone do not prove SLO, restart or GPU acceptance'},
            'reported_at': datetime.fromtimestamp(now, timezone.utc).isoformat()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--spool', required=True)
    parser.add_argument('--start')
    parser.add_argument('--stop')
    parser.add_argument('--policy')
    parser.add_argument('--last-hours', type=float)
    parser.add_argument('--min-capture-coverage', type=float)
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    policy = load_policy(args.policy) if args.policy else None
    if args.last_hours is not None:
        if args.start or args.stop or not 0 < args.last_hours <= 168:
            parser.error('--last-hours requires a duration <=168h and no explicit start/stop')
        stop = time.time() - (policy['settlement_delay_seconds'] if policy else 60)
        args.start = datetime.fromtimestamp(stop - args.last_hours * 3600, timezone.utc)
        args.stop = datetime.fromtimestamp(stop, timezone.utc)
    if not args.start or not args.stop or (policy and args.min_capture_coverage is not None):
        parser.error('provide start/stop or last-hours; policy thresholds cannot be overridden')
    report = audit(args.spool, args.start, args.stop, min_capture_coverage=args.min_capture_coverage)
    if policy:
        report = assess(report, policy)
    Path(args.output).parent.mkdir(parents=True, exist_ok=True)
    save_json(args.output, report)
    print(json.dumps(report))
    if report['acceptance']['state'] == 'FAIL':
        raise SystemExit(2)


if __name__ == '__main__':
    main()
