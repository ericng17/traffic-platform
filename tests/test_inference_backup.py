"""Failure/restore contracts of direct backup; no network, CUDA, or running jobs."""
import hashlib
import json
import sqlite3
import subprocess
import sys
import threading
import time
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from traffic_platform import inference_backup as backup


def digest(value):
    return hashlib.sha256(value).hexdigest()


@pytest.fixture
def job(tmp_path, monkeypatch):
    project, work = tmp_path / 'project', tmp_path / 'work'
    source = work / 'shard-00'
    source.mkdir(parents=True)
    (source / 'counts').mkdir()
    (project / 'src/traffic_platform').mkdir(parents=True)
    (project / 'artifacts/yolo').mkdir(parents=True)
    (project / 'src/traffic_platform/job.py').write_text('def job(): return 1\n')
    names = ['pyproject.toml', 'uv.lock', 'config/inference-138.json', 'config/detector-138.json',
             'config/cameras/cohort-138.json', 'config/cameras/roi-138.approved.json',
             'scripts/inference/run_bucket_worker.sh']
    for name in names:
        path = project / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('{}\n')
    weights = project / 'artifacts/yolo/best_counting.pt'
    weights.write_bytes(b'test weights, never deployed')
    monkeypatch.setattr(backup, 'WEIGHTS_SHA', backup.sha(weights))
    token = tmp_path / 'token'
    token.write_text('test-only-token')
    token.chmod(0o600)
    db = sqlite3.connect(source / 'checkpoint.sqlite')
    db.execute('PRAGMA journal_mode=WAL')
    db.executescript('CREATE TABLE identity(value TEXT); INSERT INTO identity VALUES("workspace");'
                     'CREATE TABLE state(key TEXT PRIMARY KEY,value TEXT);'
                     'CREATE TABLE images(image_id TEXT,status TEXT,result TEXT);'
                     'CREATE TABLE outputs(batch_id TEXT PRIMARY KEY,path TEXT,sha256 TEXT,rows INTEGER);')
    for index in range(2):
        batch = digest(str(index).encode())
        relative = f'counts/{batch}.parquet'
        payload = b'opaque committed count bytes ' + str(index).encode()
        (source / relative).write_bytes(payload)
        db.execute('INSERT INTO outputs VALUES(?,?,?,?)', (batch, relative, digest(payload), 1))
        db.execute('INSERT INTO images VALUES(?,?,?)', (str(index), 'ok', '{}'))
    db.execute('INSERT INTO images VALUES("pending", "pending", NULL)')
    db.commit()
    backup.save(source / 'detector-runtime.json', {'detector_id': 'd' * 64, 'backend': 'test'})
    config = backup.Config(work, project, 0, token, reserve_bytes=0, seed_revision='')
    yield config, db
    db.close()


class FakeHub:
    def __init__(self):
        self.snapshots = {}
        self.counter = 0
        self.readbacks = []
        self.uploads = 0
        self.receipts = 0
        self.corrupt = None
        self.break_receipt = False
        self.seed_bytes = b''
        self.public = False

    def check(self):
        backup.require(not self.public, 'BACKUP_REPOSITORY_MUST_BE_OWN_PRIVATE_DATASET')

    def revision(self, content):
        self.counter += 1
        revision = f'{self.counter:040x}'
        self.snapshots[revision] = content
        return revision

    def upload(self, stage, names, prefix, rows):
        self.uploads += 1
        return self.revision({prefix + '/' + name: (stage / name).read_bytes() for name in names})

    def metadata(self, names, revision):
        files = self.snapshots[revision]
        return {name: {'bytes': len(files[name]), 'sha256': digest(files[name])} for name in names if name in files}

    def bytes(self, path, revision):
        return self.seed_bytes

    def stream_verify(self, path, revision, checksum, size):
        self.readbacks.append(path)
        raw = self.snapshots[revision][path]
        if self.corrupt == path:
            raw += b'corruption'
        backup.require(len(raw) == size and digest(raw) == checksum, 'REMOTE_BACKUP_CHECKSUM_MISMATCH')

    def checkpoint(self, path, revision, checksum, size, cache):
        self.stream_verify(path, revision, checksum, size)
        cache.mkdir(exist_ok=True)
        target = cache / 'checkpoint.sqlite'
        target.write_bytes(self.snapshots[revision][path])
        return target

    def publish_receipt(self, proofs, receipt, snapshot_id):
        self.receipts += 1
        revision = self.revision({'backups/direct-v1/shard-00/latest.json': receipt.read_bytes(),
                                  f'backups/direct-v1/shard-00/proofs/{snapshot_id}.json': proofs.read_bytes()})
        if self.break_receipt:
            raise ConnectionError('response lost')
        return revision


def run(config, hub):
    return backup.Backup(config, hub).run()


def test_full_snapshot_restores_selected_outputs_pending_and_runtime(job):
    config, db = job
    before = backup.selected(db)
    hub = FakeHub()
    receipt = run(config, hub)
    assert receipt['passed'] and receipt['committed_rows'] == 2
    assert receipt['source_image_states'] == {'ok': 2, 'pending': 1}
    assert receipt['personal_machine_used_for_data'] is False
    raw = hub.snapshots[receipt['snapshot_commit']][config.prefix + '/checkpoint.sqlite']
    restored = config.state / 'restored.sqlite'
    restored.write_bytes(raw)
    with sqlite3.connect(restored) as conn:
        assert conn.execute('PRAGMA quick_check').fetchone()[0] == 'ok'
        assert backup.selected(conn) == before
        assert conn.execute("SELECT count(*) FROM images WHERE status='pending'").fetchone()[0] == 1
    assert (config.source / 'checkpoint.sqlite').exists()
    assert backup.selected(db) == before
    assert not (config.state / 'stage').exists()
    assert not (config.state / 'readback').exists()
    assert backup.read(config.state / 'last-success.json') == receipt


def test_corrupt_count_readback_does_not_issue_receipt_or_delete_pending(job):
    config, db = job
    hub = FakeHub()
    hub.corrupt = config.prefix + '/' + backup.selected(db)[0]['path']
    with pytest.raises(ValueError, match='REMOTE_BACKUP_CHECKSUM_MISMATCH'):
        run(config, hub)
    assert not (config.state / 'last-success.json').exists()
    assert (config.state / 'stage/checkpoint.sqlite').exists()
    assert hub.receipts == 0 and len(backup.selected(db)) == 2


def test_corrupt_checkpoint_does_not_publish_success(job):
    config, _ = job
    hub = FakeHub()
    hub.corrupt = config.prefix + '/checkpoint.sqlite'
    with pytest.raises(ValueError, match='REMOTE_BACKUP_CHECKSUM_MISMATCH'):
        run(config, hub)
    assert hub.receipts == 0 and not (config.state / 'last-success.json').exists()


def test_retry_reuses_frozen_snapshot_and_upload_commit(job):
    config, db = job
    hub = FakeHub()
    hub.corrupt = config.prefix + '/checkpoint.sqlite'
    with pytest.raises(ValueError):
        run(config, hub)
    uploaded = backup.read(config.state / 'uploaded.json')
    # Inference continues after the frozen snapshot. It must not change retry scope.
    db.execute('INSERT INTO images VALUES("new", "pending", NULL)')
    db.commit()
    hub.corrupt = None
    receipt = run(config, hub)
    assert receipt['snapshot_commit'] == uploaded['snapshot_commit'] and hub.uploads == 1
    assert receipt['source_image_states']['pending'] == 1
    assert db.execute("SELECT count(*) FROM images WHERE status='pending'").fetchone()[0] == 2


def test_lost_receipt_response_keeps_source_and_retries_same_snapshot(job):
    config, _ = job
    hub = FakeHub()
    hub.break_receipt = True
    with pytest.raises(ConnectionError):
        run(config, hub)
    assert (config.state / 'stage').is_dir()
    assert not (config.state / 'last-success.json').exists()
    hub.break_receipt = False
    receipt = run(config, hub)
    assert receipt['passed'] and hub.uploads == 1 and hub.receipts == 2


def test_prior_count_proofs_require_matching_current_remote_lfs_metadata(job):
    config, _ = job
    hub = FakeHub()
    first = run(config, hub)
    hub.readbacks.clear()
    second = run(config, hub)
    assert second['files_reused_verified'] == 2
    assert second['checkpoint_sha256']
    assert not any('/counts/' in name for name in hub.readbacks)
    assert config.prefix + '/checkpoint.sqlite' in hub.readbacks
    assert first['snapshot_commit'] != second['snapshot_commit']


def test_changed_remote_count_cannot_reuse_a_prior_proof(job):
    config, db = job
    hub = FakeHub()
    run(config, hub)
    last = backup.read(config.state / 'last-success.json')
    upload = hub.upload

    def corrupt_remote(*args):
        revision = upload(*args)
        key = config.prefix + '/' + backup.selected(db)[0]['path']
        raw = hub.snapshots[revision][key]
        hub.snapshots[revision][key] = b'x' * len(raw)
        return revision

    hub.upload = corrupt_remote
    with pytest.raises(ValueError, match='REMOTE_SNAPSHOT_LFS_CHECKSUM_MISMATCH'):
        run(config, hub)
    assert backup.read(config.state / 'last-success.json') == last


def test_trusted_seed_avoids_duplicate_body_reads_but_not_checkpoint(job):
    config, db = job
    hub = FakeHub()
    proofs = [{'path': config.prefix + '/' + p['path'], 'sha256': p['sha256'],
               'bytes': (config.source / p['path']).stat().st_size, 'state': 'VERIFIED'}
              for p in backup.selected(db)]
    hub.seed_bytes = json.dumps({'passed': True, 'repository': config.repository,
                                 'revision': 'a' * 40, 'finished_at': '2026-12-18T14:00:00Z',
                                 'files': proofs}).encode()
    config = replace(config, seed_revision='b' * 40, seed_sha256=digest(hub.seed_bytes))
    result = run(config, hub)
    assert result['files_reused_verified'] == 2
    assert not any('/counts/' in name for name in hub.readbacks)
    assert config.prefix + '/checkpoint.sqlite' in hub.readbacks


def test_bad_seed_falls_back_to_full_readback(job):
    config, _ = job
    hub = FakeHub()
    hub.seed_bytes = b'untrusted seed'
    receipt = run(replace(config, seed_revision='a' * 40, seed_sha256='f' * 64), hub)
    assert receipt['files_reused_verified'] == 0
    assert len([name for name in hub.readbacks if '/counts/' in name]) == 2


def test_insufficient_disk_never_uploads_or_deletes_source(job, monkeypatch):
    config, db = job
    hub = FakeHub()
    monkeypatch.setattr(backup.shutil, 'disk_usage', lambda _: SimpleNamespace(free=0))
    with pytest.raises(ValueError, match='BACKUP_DISK_HEADROOM_INSUFFICIENT'):
        run(config, hub)
    assert hub.uploads == 0 and len(backup.selected(db)) == 2
    assert not (config.state / 'stage').exists()


def test_public_repository_rejected_before_capture(job):
    config, _ = job
    hub = FakeHub()
    hub.public = True
    with pytest.raises(ValueError, match='BACKUP_REPOSITORY_MUST_BE_OWN_PRIVATE_DATASET'):
        run(config, hub)
    assert hub.uploads == 0 and not (config.state / 'stage').exists()


def test_pending_stage_changed_is_not_overwritten(job):
    config, _ = job
    instance = backup.Backup(config, FakeHub())
    instance.prepare()
    (config.state / 'stage/committed_outputs.json').write_text('changed')
    with pytest.raises(ValueError, match='PENDING_SNAPSHOT_CHANGED'):
        instance.prepare()
    assert (config.state / 'stage/committed_outputs.json').read_text() == 'changed'


def test_state_symlink_cannot_alias_the_inference_workspace(job):
    config, _ = job
    (config.workdir / '.hf-backup').symlink_to(config.workdir, target_is_directory=True)
    with pytest.raises(ValueError, match='UNSAFE_BACKUP_STATE_ROOT'):
        config.validate()


def test_capture_artifacts_exclude_credentials_and_cache(job):
    config, _ = job
    (config.project_root / '.env').write_text('PRIVATE_SECRET=do-not-copy')
    instance = backup.Backup(config, FakeHub())
    snapshot = instance.prepare()
    import tarfile
    with tarfile.open(instance.stage / 'artifacts/runtime-source.tar.gz') as archive:
        assert '.env' not in archive.getnames()
        assert 'src/traffic_platform/job.py' in archive.getnames()
    assert not any('.env' in name or '.cache' in name for name in snapshot['files'])


def test_single_step_backup_is_consistent_while_wal_writer_keeps_running(tmp_path):
    path = tmp_path / 'live.sqlite'
    db = sqlite3.connect(path)
    db.execute('PRAGMA journal_mode=WAL')
    db.execute('CREATE TABLE state(key TEXT PRIMARY KEY,value INTEGER)')
    db.executemany('INSERT INTO state VALUES(?,0)', [('a',), ('b',)])
    db.commit()
    stopping = threading.Event()
    progressed = threading.Event()

    def write():
        with sqlite3.connect(path) as conn:
            value = 0
            while not stopping.is_set():
                value += 1
                with conn:
                    conn.execute('UPDATE state SET value=?', (value,))
                progressed.set()
                time.sleep(0.001)

    worker = threading.Thread(target=write)
    worker.start()
    try:
        assert progressed.wait(5)
        backup.consistent_checkpoint(path, tmp_path / 'snapshot.sqlite')
        assert worker.is_alive()
        with sqlite3.connect(tmp_path / 'snapshot.sqlite') as result:
            values = result.execute('SELECT value FROM state').fetchall()
            assert values[0] == values[1]
            assert result.execute('PRAGMA quick_check').fetchone()[0] == 'ok'
    finally:
        stopping.set()
        worker.join(5)
        db.close()


def test_token_must_not_be_world_readable(job):
    config, _ = job
    config.token_file.chmod(0o644)
    with pytest.raises(ValueError, match='UNSAFE_HF_TOKEN_FILE'):
        backup.Hub(config)


def test_safe_errors_never_include_sdk_signed_urls_or_token():
    error = RuntimeError('https://private.example/object?token=NEVER_PRINT')
    error.response = SimpleNamespace(status_code=403)
    assert backup.safe_error(error) == 'RuntimeError:HTTP_403'
    assert backup.safe_error(ValueError('REMOTE_CHECKPOINT_CHECKSUM_MISMATCH')).endswith(
        ':REMOTE_CHECKPOINT_CHECKSUM_MISMATCH')
    assert 'secret' not in backup.safe_error(ValueError('secret token=abc'))


def test_backup_timeout_only_stops_its_own_subprocess_group():
    child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'], start_new_session=True)
    independent = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'], start_new_session=True)
    try:
        backup.stop_child(child)
        assert child.poll() is not None and independent.poll() is None
    finally:
        backup.stop_child(independent)


def test_backup_cycle_lock_prevents_duplicate_uploaders(job):
    config, _ = job
    instance = backup.Backup(config, FakeHub())
    with backup.lease(instance.state / 'cycle.lock'):
        with pytest.raises(ValueError, match='BACKUP_ALREADY_RUNNING'):
            instance.run()


def test_upload_adapter_uses_supported_hf_folder_arguments(job):
    config, _ = job
    hub = backup.Hub.__new__(backup.Hub)
    hub.config = config
    calls = []

    def upload_folder(*, repo_id, repo_type, folder_path, path_in_repo, allow_patterns, commit_message):
        calls.append((repo_id, repo_type, folder_path, path_in_repo, allow_patterns))
        return SimpleNamespace(oid='a' * 40)

    hub.api = SimpleNamespace(upload_folder=upload_folder)
    assert hub.upload(config.state, ['counts/file.parquet'], config.prefix, 2) == 'a' * 40
    assert calls[0][0] == config.repository


@pytest.fixture
def encrypted_job(job, tmp_path):
    from traffic_platform import backup_bundle
    config, db = job
    age = Path(__file__).resolve().parents[1] / '.tools/age-v1.4.0/age/age'
    if not age.exists():
        pytest.skip('Pinned age executable required for actual encrypted restore tests')
    keys = backup_bundle.keygen(tmp_path / 'operator-only-key', str(age.with_name('age-keygen')))
    config = replace(config, destination='encrypted_bucket', age_binary=age,
                     recipients_file=Path(keys['recipients_file']))
    return config, db, keys


class BucketAPI:
    def __init__(self):
        self.objects = {}
        self.corrupt_readback_once = False
        self.lose_upload_response = False

    def whoami(self):
        return {'name': 'ericng17'}

    def bucket_info(self, bucket):
        return SimpleNamespace(private=False)

    def get_bucket_paths_info(self, bucket, paths):
        return [SimpleNamespace(path=name, size=len(self.objects[name]))
                for name in paths if name in self.objects]

    def batch_bucket_files(self, bucket, *, add):
        for path, key in add:
            self.objects[key] = path.read_bytes()
        if self.lose_upload_response:
            self.lose_upload_response = False
            raise ConnectionError('Response lost after remote accepted the object')

    def download_bucket_files(self, bucket, files, *, raise_on_missing_files):
        for descriptor, target in files:
            raw = self.objects[descriptor.path]
            if self.corrupt_readback_once and descriptor.path.endswith('.age'):
                self.corrupt_readback_once = False
                raw = raw[:-1] + bytes([raw[-1] ^ 1])
            Path(target).write_bytes(raw)


def bucket_hub(config, api=None):
    hub = backup.BucketHub.__new__(backup.BucketHub)
    hub.config, hub.api = config, api or BucketAPI()
    hub.uri = config.backup_bucket_uri
    hub.bucket = hub.uri.removeprefix('hf://buckets/')
    hub.observer = lambda *_: None
    return hub


def test_encrypted_public_bucket_backup_restores_real_sqlite_and_all_count_parts(encrypted_job, tmp_path):
    from traffic_platform import backup_bundle
    config, db, keys = encrypted_job
    hub = bucket_hub(config)
    receipt = run(config, hub)
    assert receipt['passed'] and receipt['encrypted'] and receipt['private'] is False
    assert receipt['storage_mode'] == 'encrypted_bucket' and receipt['committed_rows'] == 2
    assert receipt['encrypted_readback_objects'] == 3
    assert not (config.state / 'stage').exists() and not (config.state / 'sealed').exists()
    assert all('/counts/' not in name and not name.endswith('.sqlite') for name in hub.api.objects)
    backup_bundle.fetch(hub, receipt, tmp_path / 'restore-download')
    backup_bundle.extract(tmp_path / 'restore-download', tmp_path / 'restored',
                          keys['identity_file'], age=str(config.age_binary))
    with sqlite3.connect(tmp_path / 'restored/checkpoint.sqlite') as restored:
        assert backup.selected(restored) == backup.selected(db)
        assert restored.execute("SELECT count(*) FROM images WHERE status='pending'").fetchone()[0] == 1
    for part in backup.selected(db):
        assert backup.sha(tmp_path / 'restored' / part['path']) == part['sha256']
    assert set(json.loads(hub.api.objects[receipt['receipt_key']])) == backup.PUBLIC_HEAD_FIELDS


def test_bad_ciphertext_readback_keeps_sealed_payload_and_does_not_publish_head(encrypted_job):
    config, _, _ = encrypted_job
    hub = bucket_hub(config)
    hub.api.corrupt_readback_once = True
    with pytest.raises(ValueError, match='ENCRYPTED_BACKUP_READBACK_CHECKSUM_MISMATCH'):
        run(config, hub)
    descriptor = backup.read(config.state / 'sealed/descriptor.json')
    assert not any(key.endswith('/latest.json') for key in hub.api.objects)
    assert not (config.state / 'last-success.json').exists()
    result = run(config, hub)
    assert result['ciphertext_sha256'] == descriptor['sha256'] and result['passed']


def test_lost_bucket_upload_response_retries_same_ciphertext(encrypted_job):
    config, _, _ = encrypted_job
    hub = bucket_hub(config)
    hub.api.lose_upload_response = True
    with pytest.raises(ConnectionError):
        run(config, hub)
    descriptor = backup.read(config.state / 'sealed/descriptor.json')
    receipt = run(config, hub)
    assert receipt['ciphertext_sha256'] == descriptor['sha256']
    assert len([key for key in hub.api.objects if key.endswith('.age')]) == 1


def test_public_bucket_adapter_rejects_plaintext_and_unexpected_head_fields(encrypted_job):
    config, _, _ = encrypted_job
    config.state.mkdir(parents=True)
    hub = bucket_hub(config)
    plaintext = config.state / 'plain.txt'
    plaintext.write_text('plaintext source')
    with pytest.raises(ValueError, match='ONLY_AGE_CIPHERTEXT_ALLOWED'):
        hub.put_verified('inference138/file.age', plaintext, backup.sha(plaintext))
    backup.save(plaintext, {'token': 'never upload', 'camera_rows': []})
    with pytest.raises(ValueError, match='UNSAFE_PUBLIC_BACKUP_HEAD_FIELDS'):
        hub.put_head(plaintext)
    assert not hub.api.objects
