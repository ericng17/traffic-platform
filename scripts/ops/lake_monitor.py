"""Bounded CPU-only monitoring for the 28-camera VPS; never starts inference or changes data."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import time


def command(args, timeout=30):
    result = subprocess.run(args, text=True, capture_output=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError('MONITOR_COMMAND_FAILED')
    return result.stdout.strip()


def unit(name):
    return dict(line.split('=', 1) for line in command(['systemctl', 'show', name, '-p', 'ActiveState',
        '-p', 'Result', '-p', 'ExecMainStatus']).splitlines() if '=' in line)


def coverage_status(report, coverage, now):
    age = now - datetime.fromisoformat(coverage['reported_at']).timestamp()
    report['coverage'] = {'state': coverage['acceptance']['state'],
        'accepted_coverage': coverage['accepted_coverage'], 'capture_coverage': coverage['capture_coverage'],
        'unavailable_cameras': coverage['unavailable_cameras'], 'age_seconds': age}
    if age > 1860 and not report.get('maintenance'):
        report['alerts'].append('CRITICAL_COVERAGE_REPORT_STALE')
    if coverage['acceptance']['state'] == 'FAIL':
        report['alerts'].append('WARN_CAMERA_COVERAGE_SLO_FAILED')
    if coverage['unavailable_cameras']:
        report['alerts'].append('WARN_CAMERA_SOURCE_UNAVAILABLE')


def collect():
    now = time.time()
    report = {'sampled_at': now, 'scope': '28-camera infrastructure; GPU/live inference excluded',
              'disk_free_bytes': shutil.disk_usage('/').free, 'alerts': [], 'inference_gate': 'WAITING_FOR_GPU'}
    report['backup'] = unit('traffic-backup.service')
    report['maintenance'] = report['backup'].get('ActiveState') in ('active', 'activating')
    ids = []
    for project in ('traffic-platform', 'traffic-camera-crawler'):
        ids.extend(command(['docker', 'ps', '-aq', '--filter', 'label=com.docker.compose.project=' + project]).split())
    containers = json.loads(command(['docker', 'inspect', *ids]))
    report['services'] = {c['Name'].lstrip('/'): {'state': c['State']['Status'], 'restarts': c['RestartCount'],
        'health': c['State'].get('Health', {}).get('Status')} for c in containers
        if c['Config']['Labels'].get('com.docker.compose.service') not in ('init', 'lake')}
    if report['disk_free_bytes'] < 1024**3 and not report['maintenance']:
        report['alerts'].append('CRITICAL_DISK_FREE_BELOW_1_GIB')
    capacity = Path('/var/lib/traffic-backup/capture-capacity.json')
    if capacity.exists():
        from traffic_platform.backup_cli import capacity_status, load_config
        status = capacity_status(load_config('/opt/traffic-platform/config/backup-hf.json'), capacity.parent)
        report['backup_capacity_required_bytes'] = status['required_bytes']
        report['backup_capacity_headroom_bytes'] = status['headroom_bytes']
        if report['disk_free_bytes'] < report['backup_capacity_required_bytes'] and not report['maintenance']:
            report['alerts'].append('WARN_BACKUP_CAPACITY_HEADROOM')
    if report['backup'].get('Result') not in ('success', None) and not report['maintenance']:
        report['alerts'].append('CRITICAL_BACKUP_FAILED')
    if not report['maintenance'] and any(c['state'] != 'running' or c['health'] == 'unhealthy'
                                        for c in report['services'].values()):
        report['alerts'].append('CRITICAL_SERVICE_NOT_READY')
    capture = Path('/var/lib/traffic-backup/last-capture.json')
    latest = Path('/var/lib/traffic-backup/latest.json')
    if latest.exists() and capture.exists():
        receipt, captured = json.loads(latest.read_text()), json.loads(capture.read_text())
        report['backup_receipt'] = {key: receipt[key] for key in ('backup_id', 'state', 'ciphertext_sha256')}
        report['backup_capture_time'] = captured['captured_at']
        age = now - datetime.fromisoformat(captured['captured_at']).timestamp()
        # A sealed capture is not evidence that this capture has a remote committed receipt.
        if captured['backup_id'] != receipt['backup_id'] or receipt['state'] != 'COMMITTED':
            report['alerts'].append('WARN_CAPTURE_NOT_COMMITTED')
        elif age > 36 * 3600:
            report['alerts'].append('CRITICAL_BACKUP_OLDER_36_HOURS')
    crawler = next(c for c in containers if c['Config']['Labels'].get('com.docker.compose.service') == 'crawler')
    root = Path(next(m['Source'] for m in crawler['Mounts'] if m['Destination'] == '/data')) / 'spool'
    with sqlite3.connect((root / 'ledger.sqlite3').as_uri() + '?mode=ro', uri=True, timeout=10) as conn:
        conn.execute('BEGIN')
        config, next_slot = conn.execute('SELECT config,next_slot FROM settings WHERE id=1').fetchone()
        config = json.loads(config)
        if len(config['node_ids']) != 28:
            raise ValueError('MONITOR_REQUIRES_28_CAMERA_COHORT')
        report['crawler'] = {'schedule_age_seconds': now - (next_slot - config['capture_interval_seconds']),
            'pending': dict(conn.execute("SELECT state,count(*) FROM slots WHERE state IN "
                "('captured','uploaded','quarantined','writing') GROUP BY state")),
            'accepted_last_5m': conn.execute("SELECT count(*) FROM slots WHERE state='accepted' AND accepted_at>?",
                                             (now - 300,)).fetchone()[0]}
    if report['crawler']['pending'].get('quarantined', 0):
        report['alerts'].append('WARN_QUARANTINED_IMAGES')
    if report['crawler']['schedule_age_seconds'] > 60 and not report['maintenance']:
        report['alerts'].append('CRITICAL_CRAWLER_STALE')
    coverage = Path('/var/lib/traffic-camera-coverage/latest.json')
    if coverage.exists():
        coverage_status(report, json.loads(coverage.read_text()), now)
    else:
        report['alerts'].append('WARN_COVERAGE_REPORT_MISSING')
    sql = """BEGIN READ ONLY; SELECT json_build_object(
      'pending_events',(SELECT count(*) FROM outbox WHERE lane='live' AND sent_at IS NULL),
      'dirty_minutes',(SELECT count(*) FROM dirty_minutes WHERE lane='live'),
      'image_counts',(SELECT count(*) FROM image_count_records WHERE lane='live'),
      'latest_gold',(SELECT max(committed_at) FROM lake_commits WHERE lane='live'
         AND dataset='minute_series_v1' AND state='COMMITTED')); COMMIT;"""
    report['pipeline'] = json.loads(command(['docker', 'exec', 'traffic-platform-postgres-1', 'psql', '-qAt',
                                           '-U', 'traffic', '-d', 'traffic_platform', '-c', sql]))
    report['resources'] = [json.loads(line) for line in command(['docker', 'stats', '--no-stream',
        '--format', '{{json .}}', *[c['Id'] for c in containers if c['State']['Running']]]).splitlines()]
    return report


def record(directory, report):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    day = datetime.fromtimestamp(report['sampled_at'], timezone.utc).strftime('%Y-%m-%d')
    with open(directory / (day + '.jsonl'), 'a') as stream:
        stream.write(json.dumps(report) + '\n')
    temporary = directory / 'latest.partial'
    temporary.write_text(json.dumps(report, indent=2))
    temporary.replace(directory / 'latest.json')
    for path in directory.glob('*.jsonl'):
        if re.fullmatch(r'\d{4}-\d{2}-\d{2}\.jsonl', path.name) and not path.is_symlink():
            if time.time() - path.stat().st_mtime > 8 * 86400:
                path.unlink()


def summarize(directory, minimum_seconds=86400):
    rows, malformed = [], 0
    for path in Path(directory).glob('*.jsonl'):
        for line in path.read_text().splitlines():
            try:
                rows.append(json.loads(line))
            except ValueError:
                malformed += 1
    rows.sort(key=lambda row: row['sampled_at'])
    if rows:
        cutoff = rows[-1]['sampled_at'] - minimum_seconds
        prior = [i for i, row in enumerate(rows) if row['sampled_at'] <= cutoff]
        rows = rows[max(prior) if prior else 0:]
    duration = rows[-1]['sampled_at'] - rows[0]['sampled_at'] if rows else 0
    gaps = [b['sampled_at'] - a['sampled_at'] for a, b in zip(rows, rows[1:])]
    failures = sum(any(alert.startswith('CRITICAL_') for alert in row.get('alerts', [])) for row in rows)
    passed = duration >= minimum_seconds and max(gaps, default=0) <= 900 and not failures and not malformed
    return {'state': 'PASS' if passed else 'COLLECTING' if duration < minimum_seconds else 'FAIL',
            'scope': 'sampled infrastructure soak; not GPU E2E or camera coverage SLO',
            'samples': len(rows), 'duration_seconds': duration, 'critical_samples': failures,
            'max_sample_gap_seconds': max(gaps, default=0), 'malformed_records': malformed,
            'inference_gate': 'WAITING_FOR_GPU'}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output-dir', default='/var/lib/traffic-lake-monitor')
    parser.add_argument('--summary', action='store_true')
    args = parser.parse_args()
    if args.summary:
        print(json.dumps(summarize(args.output_dir)))
    else:
        result = collect()
        record(args.output_dir, result)
        print(json.dumps({'sampled_at': result['sampled_at'], 'alerts': result['alerts']}))
