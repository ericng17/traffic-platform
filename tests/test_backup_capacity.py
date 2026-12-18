import importlib.util
from pathlib import Path

import pytest


spec = importlib.util.spec_from_file_location('capacity', Path(__file__).parents[1] / 'scripts/ops/backup_capacity.py')
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


def test_capacity_reclaim_is_bounded_and_keeps_the_reserve_guard(tmp_path, monkeypatch):
    observations = iter([{'headroom_bytes': -1, 'sufficient': False},
                         {'headroom_bytes': 100, 'sufficient': True}])
    monkeypatch.setattr(module, 'capacity_status', lambda *_: next(observations))
    commands = []
    report = module.check({'work_dir': str(tmp_path)}, True, lambda cmd, **_: commands.append(cmd))
    assert report['state'] == 'PASS'
    assert commands == [['docker', 'builder', 'prune', '--force', '--filter', 'until=24h', '--keep-storage', '1GB']]


def test_capacity_does_not_prune_without_apply_and_cannot_claim_pass(tmp_path, monkeypatch):
    monkeypatch.setattr(module, 'capacity_status', lambda *_: {'headroom_bytes': -1, 'sufficient': False})
    result = module.check({'work_dir': str(tmp_path)}, False, lambda *_: pytest.fail('dry-run must not prune'))
    assert result['state'] == 'BLOCKED_CAPACITY' and not result['build_cache_reclaim_attempted']


def test_capacity_leaves_cache_alone_with_sufficient_headroom(tmp_path, monkeypatch):
    monkeypatch.setattr(module, 'capacity_status', lambda *_: {'headroom_bytes': 1024**3, 'sufficient': True})
    assert module.check({'work_dir': str(tmp_path)}, True,
                        lambda *_: pytest.fail('no cleanup needed'))['state'] == 'PASS'
