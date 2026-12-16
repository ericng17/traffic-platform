import importlib.util
from pathlib import Path

import pytest


spec = importlib.util.spec_from_file_location(
    'storage_maintenance', Path(__file__).parents[1] / 'scripts/ops/lake_storage_maintenance.py')
maintenance = importlib.util.module_from_spec(spec)
spec.loader.exec_module(maintenance)


def setup_host(tmp_path, monkeypatch):
    root = tmp_path / 'volume'
    cache = root / 'hf/xet'
    cache.mkdir(parents=True)
    (cache / 'derived').write_bytes(b'cache')
    spool = root / 'spool/images'
    spool.mkdir(parents=True)
    (spool / 'pending.jpg').write_bytes(b'pending-must-survive')
    info = {'Id': 'test-crawler', 'State': {'Running': True},
            'Config': {'Labels': {'com.docker.compose.service': 'crawler'}},
            'Mounts': [{'Destination': '/data', 'Source': str(root)}]}
    monkeypatch.setattr(maintenance, 'inspect_container', lambda _: info)
    calls = []
    monkeypatch.setattr(maintenance.subprocess, 'run', lambda args, **kwargs: calls.append(args))
    return root, cache, calls


def test_default_report_does_not_stop_or_delete(tmp_path, monkeypatch):
    _, cache, calls = setup_host(tmp_path, monkeypatch)
    report = maintenance.maintain('crawler')
    assert not report['applied'] and cache.exists() and calls == []


def test_clear_only_derived_cache_and_resume_crawler(tmp_path, monkeypatch):
    root, cache, calls = setup_host(tmp_path, monkeypatch)
    report = maintenance.maintain('crawler', apply=True, clear_hf_cache=True)
    assert report['applied'] and not cache.exists()
    assert (root / 'spool/images/pending.jpg').read_bytes() == b'pending-must-survive'
    assert calls == [['docker', 'stop', '--time', '30', 'test-crawler'], ['docker', 'start', 'test-crawler']]


def test_cleanup_failure_still_resumes_previous_service(tmp_path, monkeypatch):
    _, _, calls = setup_host(tmp_path, monkeypatch)
    monkeypatch.setattr(maintenance.shutil, 'rmtree', lambda *_: (_ for _ in ()).throw(PermissionError()))
    with pytest.raises(PermissionError):
        maintenance.maintain('crawler', apply=True, clear_hf_cache=True)
    assert calls[-1] == ['docker', 'start', 'test-crawler']


def test_external_cache_symlink_is_rejected(tmp_path, monkeypatch):
    _, cache, calls = setup_host(tmp_path, monkeypatch)
    maintenance.shutil.rmtree(cache)
    outside = tmp_path / 'outside'
    outside.mkdir()
    cache.symlink_to(outside, target_is_directory=True)
    with pytest.raises(ValueError, match='UNSAFE_CRAWLER_CACHE_PATH'):
        maintenance.maintain('crawler', apply=True, clear_hf_cache=True)
    assert outside.exists() and calls == []
