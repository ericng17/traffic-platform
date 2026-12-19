import importlib.util
from pathlib import Path

import pytest


@pytest.fixture
def dashboard(monkeypatch):
    directory = Path(__file__).resolve().parents[1] / 'scripts/inference'
    monkeypatch.syspath_prepend(str(directory))
    spec = importlib.util.spec_from_file_location('direct_backup_dashboard', directory / 'dashboard_138.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def worker(index, *, direct=True):
    report = {'passed': True, 'private': True, 'mode': 'direct_gpu_to_hf', 'shard': index,
              'repository': 'ericng17/traffic-yolov8-138cam-inference', 'committed_rows': 200,
              'verified_at': '2026-12-19T00:00:00Z', 'snapshot_commit': 'a' * 40}
    return {'shard': index, 'reachable': True, 'exported_rows': 250,
            'backup': {'process_running': True, 'supervisor': {'enabled': True, 'heartbeat_at': 995,
                                                              'last_exit_code': 0, 'next_run_at': 1500},
                       'status': {'phase': 'idle'}, 'last_success': report if direct else {}}}


@pytest.fixture
def verification():
    return {'passed': True, 'revision': 'b' * 40, 'finished_at': '2026-12-18T14:00:00Z',
            'shards': [{'shard': i, 'rows': 100, 'snapshot_created_at': '2026-12-18T10:00:00Z'}
                       for i in [0, 1]]}


def test_two_fresh_supervisors_with_verified_direct_receipts_are_healthy(dashboard, verification):
    status, reports = dashboard.backup_status([worker(0), worker(1)], verification, now=1000)
    assert status['healthy'] and status['process_running']
    assert [r['committed_rows'] for r in reports] == [200, 200]


def test_first_cycle_is_not_green_before_verified_receipts(dashboard, verification):
    status, reports = dashboard.backup_status([worker(0, direct=False), worker(1, direct=False)],
                                             verification, now=1000)
    assert status['process_running'] and not status['healthy']
    assert 'xác minh' in status['label']
    assert [r['committed_rows'] for r in reports] == [100, 100]


def test_stale_heartbeat_is_not_an_active_backup(dashboard, verification):
    workers = [worker(0), worker(1)]
    workers[1]['backup']['supervisor']['heartbeat_at'] = 100
    status, _ = dashboard.backup_status(workers, verification, now=1000)
    assert not status['healthy'] and not status['shards'][1]['active']
    assert '1/2' in status['label']


def test_unreachable_gpu_is_unknown_even_if_last_response_had_process(dashboard, verification):
    workers = [worker(0), worker(1)]
    workers[0]['reachable'] = False
    status, _ = dashboard.backup_status(workers, verification, now=1000)
    assert not status['shards'][0]['active'] and not status['healthy']


def test_failed_cycle_keeps_last_good_snapshot_but_is_not_green(dashboard, verification):
    workers = [worker(0), worker(1)]
    workers[0]['backup']['status'] = {'phase': 'error', 'error': 'REMOTE_CHECKPOINT_CHECKSUM_MISMATCH'}
    status, reports = dashboard.backup_status(workers, verification, now=1000)
    assert not status['healthy'] and status['process_running']
    assert 'retry' in status['label'] and reports[0]['committed_rows'] == 200


@pytest.mark.parametrize('field,value', [('shard', 9), ('repository', 'other/repo'),
                                        ('private', False), ('snapshot_commit', 'main'), ('committed_rows', None)])
def test_invalid_remote_receipt_uses_only_verified_fallback(dashboard, verification, field, value):
    workers = [worker(0), worker(1)]
    workers[0]['backup']['last_success'][field] = value
    status, reports = dashboard.backup_status(workers, verification, now=1000)
    assert not status['healthy'] and reports[0]['committed_rows'] == 100
    assert reports[0]['source_snapshot_at'] != reports[0]['verified_at']


def test_no_connections_never_claims_backups_are_running(dashboard, verification):
    status, reports = dashboard.backup_status([], verification, now=1000)
    assert not status['healthy'] and not status['process_running']
    assert len(reports) == 2


def test_hourly_encrypted_bucket_receipts_are_recognized(dashboard, verification):
    workers = [worker(0), worker(1)]
    for index, w in enumerate(workers):
        w['backup']['supervisor']['interval_seconds'] = 3600
        w['backup']['last_success'] = {
            'passed': True, 'private': False, 'mode': 'direct_gpu_to_hf', 'shard': index,
            'storage_mode': 'encrypted_bucket', 'bucket_uri': 'hf://buckets/ericng17/traffic-platform-backups',
            'encrypted': True, 'encryption': 'age', 'state': 'COMMITTED', 'committed_rows': 200,
            'descriptor_sha256': 'c' * 64, 'descriptor_key': f'inference138/v1/shard-{index:02d}/id/hash.json',
        }
    status, reports = dashboard.backup_status(workers, verification, now=1000)
    assert status['healthy'] and status['shards'][0]['interval_seconds'] == 3600
    assert all(r['storage_mode'] == 'encrypted_bucket' for r in reports)


def test_encrypted_receipt_for_another_shard_is_not_accepted(dashboard, verification):
    workers = [worker(0), worker(1)]
    workers[0]['backup']['last_success'] = {
        'passed': True, 'mode': 'direct_gpu_to_hf', 'shard': 0, 'committed_rows': 200,
        'storage_mode': 'encrypted_bucket', 'bucket_uri': 'hf://buckets/ericng17/traffic-platform-backups',
        'encrypted': True, 'encryption': 'age', 'state': 'COMMITTED',
        'descriptor_sha256': 'c' * 64, 'descriptor_key': 'inference138/v1/shard-01/id/hash.json',
    }
    status, reports = dashboard.backup_status(workers, verification, now=1000)
    assert not status['healthy'] and reports[0]['committed_rows'] == 100
