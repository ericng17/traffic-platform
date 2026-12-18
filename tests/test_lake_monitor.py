import importlib.util
import json
from pathlib import Path


spec = importlib.util.spec_from_file_location('monitor', Path(__file__).parents[1] / 'scripts/ops/lake_monitor.py')
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


def test_soak_needs_actual_duration_and_contiguous_samples(tmp_path):
    file = tmp_path / 'sample.jsonl'
    rows = [{'sampled_at': t, 'alerts': []} for t in range(0, 86401, 300)]
    file.write_text('\n'.join(json.dumps(row) for row in rows[:-1]))
    assert module.summarize(tmp_path)['state'] == 'COLLECTING'
    file.write_text('\n'.join(json.dumps(row) for row in rows))
    assert module.summarize(tmp_path)['state'] == 'PASS'
    rows[20]['alerts'] = ['CRITICAL_BACKUP_FAILED']
    file.write_text('\n'.join(json.dumps(row) for row in rows))
    assert module.summarize(tmp_path)['state'] == 'FAIL'
    for row in rows:
        row['alerts'] = []
    file.write_text('\n'.join(json.dumps(row) for row in rows[:20] + rows[30:]))
    assert module.summarize(tmp_path)['state'] == 'FAIL'


def test_soak_uses_latest_day_without_hiding_gaps_or_corrupt_records(tmp_path):
    rows = [{'sampled_at': t, 'alerts': ['CRITICAL_OLD'] if t == 0 else []} for t in range(0, 172801, 300)]
    file = tmp_path / 'sample.jsonl'
    file.write_text('\n'.join(json.dumps(row) for row in rows))
    result = module.summarize(tmp_path)
    assert result['state'] == 'PASS' and result['duration_seconds'] == 86400
    file.write_text(file.read_text() + '\nbroken-json')
    assert module.summarize(tmp_path)['state'] == 'FAIL'


def test_camera_slo_failure_and_missing_source_remain_visible_after_infrastructure_soak():
    report = {'alerts': [], 'maintenance': False}
    coverage = {'reported_at': '2026-12-18T00:00:00Z', 'acceptance': {'state': 'FAIL'},
                'accepted_coverage': .94, 'capture_coverage': .94, 'unavailable_cameras': ['camera']}
    module.coverage_status(report, coverage, 1797552000 + 1900)
    assert 'WARN_CAMERA_COVERAGE_SLO_FAILED' in report['alerts']
    assert 'WARN_CAMERA_SOURCE_UNAVAILABLE' in report['alerts']
    assert 'CRITICAL_COVERAGE_REPORT_STALE' in report['alerts']
