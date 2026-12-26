import importlib.util
import io
import json
from pathlib import Path
import subprocess


def module(name):
    path = Path(__file__).parents[1] / 'scripts/ops' / (name + '.py')
    spec = importlib.util.spec_from_file_location(name, path)
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


def test_log_redaction_keeps_timing_and_removes_transport_credentials():
    reader = module('gpu_log_snapshot')
    raw = ('batch seconds=23.7 postgresql://u:secret@host/db '
           'Bearer test-token-secret hf_abcdefghijklmnop '
           'https://store/image?X-Amz-Signature=signature-secret&credential=identity-secret')
    value = reader.redact(raw)
    assert 'batch seconds=23.7' in value
    for secret in ('u:secret@host', 'test-token-secret', 'hf_abcdefghijklmnop', 'signature-secret', 'identity-secret'):
        assert secret not in value


def test_snapshot_timeout_cannot_publish_exception_output_or_fake_success(tmp_path, monkeypatch):
    reader = module('gpu_log_snapshot')
    def timeout(*args, **kwargs):
        raise subprocess.TimeoutExpired('ssh', 18, output='postgresql://user:secret@host/db')
    monkeypatch.setattr(reader.subprocess, 'run', timeout)
    output = tmp_path / 'status.json'
    result = reader.snapshot({'host': 'example.com', 'port': 22, 'user': 'root',
                              'key': '/test/key', 'known_hosts': '/test/known', 'output': str(output)})
    assert result['state'] == 'error'
    assert 'secret' not in output.read_text()
    assert 'log' not in result


def test_snapshot_preserves_stalled_stage_without_exposing_extra_worker_fields(tmp_path, monkeypatch):
    reader = module('gpu_log_snapshot')
    worker = {'worker_id': 'gpu-03', 'phase': 'running', 'heartbeat_at': 100,
              'last_progress': {'phase': 'download_decode', 'at': 80, 'batch': 3},
              'last_progress_at': 80, 'env_file': '/private/worker.env'}
    monkeypatch.setattr(reader.subprocess, 'run', lambda *a, **kw: subprocess.CompletedProcess(
        a, 0, json.dumps({'worker': worker, 'log': 'waiting for source'}), ''))
    result = reader.snapshot({'host': 'example.com', 'port': 22, 'user': 'root',
                              'key': '/test/key', 'known_hosts': '/test/known',
                              'output': str(tmp_path / 'status.json')})
    assert result['worker']['last_progress'] == worker['last_progress']
    assert result['worker']['last_progress_at'] == 80
    assert 'env_file' not in result['worker']


def test_forced_key_preserves_existing_operator_keys_and_is_idempotent(tmp_path, monkeypatch):
    deploy = module('deploy_operations_domain')
    home = tmp_path / 'home'
    (home / '.ssh').mkdir(parents=True)
    path = home / '.ssh/authorized_keys'
    original = 'ssh-ed25519 EXISTINGONE operator-one\nssh-ed25519 EXISTINGTWO operator-two\n'
    path.write_text(original)
    monkeypatch.setattr(Path, 'home', lambda: home)
    payload = {'public_key': 'ssh-ed25519 TESTKEY traffic28-operations-log-reader',
               'state': '/workspace/traffic-platform-28/.workers/gpu-02'}
    for _ in range(2):
        monkeypatch.setattr('sys.stdin', io.StringIO(json.dumps(payload)))
        exec(deploy.gpu_key_source(), {})
    result = path.read_text()
    assert result.startswith(original)
    assert len(result.splitlines()) == 3
    assert result.splitlines()[-1].startswith('restrict,command="python3 -c ')
    assert "worker.log" in result.splitlines()[-1]
    assert path.stat().st_mode & 0o777 == 0o600
