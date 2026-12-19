import importlib.util
import json
from pathlib import Path
import signal
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from traffic_platform import gpu_agent, worker
from traffic_platform.settings import Settings


@pytest.fixture
def pool_ops():
    spec = importlib.util.spec_from_file_location('gpu_pool_ops', 'scripts/ops/gpu_pool.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def config(tmp_path):
    state = tmp_path / '.workers/gpu-01'
    state.mkdir(parents=True)
    env = tmp_path / 'worker.env'
    env.write_text('DATABASE_URL=postgresql://worker:fixture@127.0.0.1:56432/platform\n'
                   'KAFKA_SERVERS=127.0.0.1:29092\nLANE=live\n')
    return dict(root=str(tmp_path), state=str(state), worker_id='gpu-01', detector_id='a' * 64,
                group_suffix='hcm28-live-v1', batch_size=8, download_workers=4,
                cache_max_bytes=512 * 1024**2, env_file=str(env), gpu=0, max_run_seconds=0,
                start_at='2026-12-19T16:00:00+00:00')


def test_worker_ids_share_group_and_keep_committed_offsets(monkeypatch, tmp_path):
    configs = []
    def consumer(config):
        configs.append(config)
        client = MagicMock()
        client.consume.return_value = []
        return client
    monkeypatch.setattr(worker, 'Consumer', consumer)
    detector = SimpleNamespace(detector_id='detector-a')
    for name in ('gpu-01', 'gpu-02'):
        worker.work(MagicMock(), Settings(), detector, tmp_path / name, once=True,
                    group_suffix='pool', worker_id=name)
    assert configs[0]['group.id'] == configs[1]['group.id']
    assert configs[0]['client.id'] != configs[1]['client.id']
    assert all(config['enable.auto.commit'] is False for config in configs)
    with pytest.raises(ValueError, match='INVALID_WORKER_ID'):
        worker.work(MagicMock(), Settings(), detector, worker_id='invalid id')


def test_pool_command_pins_runtime_and_preserves_group(config):
    command = gpu_agent.worker_command(config)
    assert command[command.index('--expected-detector-id') + 1] == config['detector_id']
    assert command[command.index('--group-suffix') + 1] == 'hcm28-live-v1'
    assert command[command.index('--start-at') + 1] == config['start_at']
    assert command[command.index('--captured-after') + 1] == config['start_at']
    assert command[command.index('--cache-max-bytes') + 1] == str(512 * 1024**2)


def test_pool_configuration_and_environment_are_bounded(config, tmp_path):
    path = tmp_path / 'config.json'
    path.write_text(json.dumps(config))
    assert gpu_agent.load_config(path)['worker_id'] == 'gpu-01'
    env = gpu_agent.environment(config)
    assert env['CUDA_VISIBLE_DEVICES'] == '0'
    assert env['HF_XET_CHUNK_CACHE_SIZE_BYTES'] == '0'
    assert env['LANE'] == 'live'
    Path(config['env_file']).write_text('PATH=/untrusted\n')
    with pytest.raises(ValueError, match='UNEXPECTED_POOL_ENVIRONMENT_FIELD'):
        gpu_agent.environment(config)
    config['cache_max_bytes'] = 1
    path.write_text(json.dumps(config))
    with pytest.raises(ValueError, match='CACHE_MUST_FIT_BATCH'):
        gpu_agent.load_config(path)


def test_worker_lease_and_foreign_pid_are_not_owned(config):
    lock = Path(config['state']) / 'worker.lock'
    with gpu_agent.lease(lock):
        with pytest.raises(ValueError, match='ALREADY_RUNNING'):
            with gpu_agent.lease(lock):
                pass
    assert gpu_agent.status(config)['process_running'] is False


def test_budget_drains_only_own_child_and_keeps_final_status(config, monkeypatch):
    config['max_run_seconds'] = 1
    code = ('import json,signal,time,sys; signal.signal(signal.SIGTERM,lambda *_:sys.exit(0)); '
            'print(json.dumps({"stage":"yolo","images":8,"submitted":8}),flush=True); time.sleep(30)')
    monkeypatch.setattr(gpu_agent, 'worker_command', lambda _: [sys.executable, '-u', '-c', code])
    monkeypatch.setattr(gpu_agent, 'tunnel', lambda _: None)
    previous = signal.getsignal(signal.SIGTERM)
    gpu_agent.watch(config)
    report = json.loads((Path(config['state']) / 'status.json').read_text())
    assert report['phase'] == 'stopped' and report['drained'] is True
    assert report['last_exit_code'] == 0 and report['child_pid'] is None
    assert report['last_batch']['submitted'] == 8
    assert signal.getsignal(signal.SIGTERM) == previous
    assert (Path(config['state']) / 'worker.log').stat().st_size > 0


def test_cli_rejects_different_runtime_before_inference(monkeypatch):
    from traffic_platform import cli
    monkeypatch.setattr(sys, 'argv', ['traffic-platform', 'worker', '--detector-config', 'config.json',
                                     '--expected-detector-id', 'expected'])
    monkeypatch.setattr(worker, 'YoloDetector', lambda *_: SimpleNamespace(detector_id='different'))
    infer = MagicMock()
    monkeypatch.setattr(worker, 'work', infer)
    with pytest.raises(ValueError, match='POOL_DETECTOR_ID_MISMATCH'):
        cli.main()
    infer.assert_not_called()


def test_duplicate_gpu_registration_is_rejected(pool_ops, tmp_path):
    config = pool_ops.load(Path('config/gpu-pool.example.json'))
    config['workers']['duplicate'] = dict(config['workers']['gpu-01'])
    path = tmp_path / 'pool.json'
    path.write_text(json.dumps(config))
    with pytest.raises(ValueError, match='DUPLICATE_GPU_POOL_DEVICE'):
        pool_ops.load(path)


def test_provider_stop_requires_explicit_credentials(pool_ops, monkeypatch):
    monkeypatch.delenv('RUNPOD_API_KEY', raising=False)
    with pytest.raises(ValueError, match='RELEASE_REQUIRES'):
        pool_ops.release_pod('test-pod')
    request = MagicMock()
    request.return_value.__enter__.return_value.read.return_value = b'{}'
    monkeypatch.setattr(pool_ops, 'urlopen', request)
    monkeypatch.setenv('RUNPOD_API_KEY', 'fixture-token')
    result = pool_ops.release_pod('test-pod')
    assert result['stop_requested']
    sent = request.call_args.args[0]
    assert sent.full_url == 'https://api.runpod.io/v2/pods/test-pod/action'
    assert json.loads(sent.data) == {'action': 'stop'}


@pytest.mark.integration
def test_bulk_counts_retry_collision_and_connection_reuse(integration_store):
    from traffic_platform.store import WorkerStore
    from traffic_platform.contracts import CountEvent, digest
    store = WorkerStore(integration_store.database_url)
    payload = CountEvent(event_id=digest(['image-a', 'detector']), image_id='image-a',
                         camera_id='camera', captured_at='2026-12-19T16:00:00Z', detector_id='detector',
                         status='ok', counts=[1, 0, 0, 0]).model_dump(mode='json')
    events = [('count:a', 'traffic.live.counts.v1', 'camera', payload)]
    try:
        with store.connect() as conn:
            identity = conn.info.backend_pid
            store.enqueue_many(conn, 'live', events)
        with store.connect() as conn:
            assert conn.info.backend_pid == identity
            store.enqueue_many(conn, 'live', events)
        conflicting = {**payload, 'counts': [999, 0, 0, 0]}
        with pytest.raises(ValueError, match='COLLISION'):
            with store.connect() as conn:
                store.enqueue_many(conn, 'live', [('count:new', 'traffic.live.counts.v1', 'camera', payload),
                                                  ('count:a', 'traffic.live.counts.v1', 'camera', conflicting)])
        with store.connect() as conn:
            assert conn.execute("SELECT count(*) AS n FROM outbox WHERE event_id='count:new'").fetchone()['n'] == 0
            assert conn.execute("SELECT payload FROM outbox WHERE event_id='count:a'").fetchone()['payload'] == payload
    finally:
        store.close()


def test_failed_gpu_switch_restarts_old_even_if_new_host_is_unreachable(pool_ops, monkeypatch):
    config = pool_ops.load(Path('config/gpu-pool.example.json'))
    config['workers']['gpu-02'] = {**config['workers']['gpu-01'], 'host': 'other-gpu'}
    monkeypatch.setattr(pool_ops, 'load', lambda _: config)
    monkeypatch.setattr(pool_ops, 'install_config', lambda *_: None)
    monkeypatch.setattr(sys, 'argv', ['gpu_pool.py', 'switch', 'gpu-01', 'gpu-02'])
    calls = []
    def agent(config, name, command):
        calls.append((name, command))
        if name == 'gpu-02' and command in ('start', 'drain'):
            raise ConnectionError('new host disconnected')
        return {'process_running': False}
    monkeypatch.setattr(pool_ops, 'agent', agent)
    with pytest.raises(ConnectionError):
        pool_ops.main()
    assert calls[-1] == ('gpu-01', 'start')
