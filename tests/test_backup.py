import io
import os
import shutil
import subprocess
import tarfile
from pathlib import Path

import pytest

from traffic_platform.backup_bundle import (
    AGE_HEADER, PUBLIC_FIELDS, extract, fetch, keygen, publish, save_json, seal, sha256,
)
from traffic_platform.backup_capture import DockerCapture, copy_source
from traffic_platform.backup_cli import capture_preflight, load_config, pending_bundles, prune_local, run_backup
from traffic_platform.lake_storage import ObjectStore

AGE = Path(__file__).resolve().parents[1] / '.tools/age-v1.4.0/age/age'
KEYGEN = AGE.with_name('age-keygen')


def test_capture_preflight_rejects_low_disk_before_stopping_services(tmp_path, monkeypatch):
    save_json(tmp_path / 'latest.json', {'bytes': 1024**3})
    monkeypatch.setattr('traffic_platform.backup_cli.shutil.disk_usage', lambda _: shutil._ntuple_diskusage(
        8 * 1024**3, 6 * 1024**3, 2 * 1024**3))
    with pytest.raises(ValueError, match='CAPTURE_PREFLIGHT_DISK_RESERVE'):
        capture_preflight({'min_free_bytes': 1024**3}, tmp_path)


def test_capture_preflight_uses_measured_source_when_compression_hides_disk_need(tmp_path, monkeypatch):
    save_json(tmp_path / 'latest.json', {'bytes': 100 * 1024**2})
    save_json(tmp_path / 'capture-capacity.json', {'source_bytes': 2 * 1024**3, 'files': 100})
    monkeypatch.setattr('traffic_platform.backup_cli.shutil.disk_usage', lambda _: shutil._ntuple_diskusage(
        8 * 1024**3, 5 * 1024**3, 3 * 1024**3))
    with pytest.raises(ValueError, match='CAPTURE_PREFLIGHT_DISK_RESERVE'):
        capture_preflight({'min_free_bytes': 1024**3}, tmp_path)


def test_resume_existing_backup_does_not_capture_a_second_snapshot(tmp_path, monkeypatch):
    from traffic_platform import backup_cli
    config = load_config('config/backup-hf.json')
    config.update(work_dir=str(tmp_path), age_binary=__file__, recipients_file=str(tmp_path / 'public'))
    pending = tmp_path / ('sealed-' + '1' * 32)
    pending.mkdir()
    save_json(pending / 'descriptor.json', {'bytes': 50})
    monkeypatch.setenv('HF_TOKEN', 'test-only-token')
    monkeypatch.setattr(backup_cli, 'recipients', lambda _: [])
    receipt = {'backup_id': '1' * 32, 'state': 'COMMITTED', 'bytes': 50}
    monkeypatch.setattr(backup_cli, 'upload_container', lambda cfg, bundle=None: receipt)
    monkeypatch.setattr('traffic_platform.backup_capture.DockerCapture.capture',
                        lambda *_: pytest.fail('must not pause writers or capture after a retry'))
    result = run_backup(config)
    assert result['resumed_existing'] and result['state'] == 'COMMITTED'
    assert (pending / 'receipt.json').exists()


def test_upload_timeout_removes_only_its_container_and_keeps_ciphertext(tmp_path, monkeypatch):
    from traffic_platform.backup_cli import upload_container
    config = load_config('config/backup-hf.json')
    (tmp_path / 'bundle.tar.gz.age').write_bytes(b'ciphertext-kept')
    monkeypatch.setenv('HF_TOKEN', 'private-test-token')
    monkeypatch.setattr('traffic_platform.backup_cli.shutil.disk_usage', lambda _: shutil._ntuple_diskusage(
        8 * 1024**3, 0, 8 * 1024**3))
    monkeypatch.setattr('traffic_platform.backup_cli.subprocess.check_output',
                        lambda args, **kw: (_ for _ in ()).throw(subprocess.TimeoutExpired(args, 1)))
    calls = []
    monkeypatch.setattr('traffic_platform.backup_cli.subprocess.run', lambda args, **kw: calls.append(args))
    with pytest.raises(RuntimeError, match='UPLOAD_TIMEOUT'):
        upload_container(config, tmp_path)
    assert calls[0][:3] == ['docker', 'rm', '-f']
    assert calls[0][3].startswith('traffic-backup-upload-')
    assert (tmp_path / 'bundle.tar.gz.age').read_bytes() == b'ciphertext-kept'


def test_upload_uses_bounded_native_buffers_without_exposing_token(monkeypatch):
    from traffic_platform import backup_cli
    calls = []
    monkeypatch.setenv('HF_TOKEN', 'private-test-token')
    def completed(command, **kwargs):
        calls.append(command)
        return '{"state":"COMMITTED"}'
    monkeypatch.setattr(backup_cli.subprocess, 'check_output', completed)
    assert backup_cli.upload_container({'backup_image': 'test-backup', 'bucket_uri': 'hf://buckets/test/backup'})['state'] == 'COMMITTED'
    command = calls[0]
    assert '--memory=1g' in command
    assert 'HF_XET_RECONSTRUCTION_DOWNLOAD_BUFFER_LIMIT=128mb' in command
    assert 'HF_XET_DATA_MAX_CONCURRENT_FILE_INGESTION=1' in command
    assert 'HF_XET_FIXED_UPLOAD_CONCURRENCY=2' in command
    assert 'HF_XET_FIXED_DOWNLOAD_CONCURRENCY=2' in command
    assert 'HF_XET_RECONSTRUCTION_MIN_PREFETCH_BUFFER=32mb' in command
    assert 'private-test-token' not in ' '.join(command)


def test_backup_refreshes_containers_after_waiting_for_lake(monkeypatch):
    capture = DockerCapture(load_config('config/backup-hf.json'))
    objects = [{'Id': name, 'State': {'Status': 'running'},
                'Config': {'Labels': {'com.docker.compose.service': name}}} for name in ('postgres', 'api', 'kafka')]
    gone = {'Id': 'one-off-already-removed', 'State': {'Status': 'running'},
            'Config': {'Labels': {'com.docker.compose.service': 'lake'}}}
    calls = []
    snapshots = iter([objects + [gone], objects])
    monkeypatch.setattr(capture, 'containers', lambda: next(snapshots))
    monkeypatch.setattr('traffic_platform.backup_capture.active', lambda _: False)
    monkeypatch.setattr('traffic_platform.backup_capture.run', lambda args, **kw: calls.append(args) or '')
    with capture.quiesce():
        pass
    assert all('one-off-already-removed' not in call for call in calls)


@pytest.fixture(scope='module')
def keys(tmp_path_factory):
    if not AGE.exists():
        pytest.skip('install the pinned age release using scripts/install_backup_tools.py')
    root = tmp_path_factory.mktemp('backup-keys')
    return keygen(root / 'owner', str(KEYGEN)), keygen(root / 'other', str(KEYGEN))


@pytest.fixture
def bundle(tmp_path, keys):
    source = tmp_path / 'source'
    source.mkdir()
    (source / '.env').write_text('API_TOKEN=never-publish-this-secret\n')
    (source / 'database.dump').write_bytes(b'PGDMP fixture metadata and image index rows')
    (source / 'stream.sh').write_text('#!/bin/sh\ntrue\n')
    (source / 'stream.sh').chmod(0o700)
    output = tmp_path / 'sealed'
    descriptor = seal(source, output, keys[0]['recipients_file'], str(AGE), backup_id='known-backup')
    store = ObjectStore('file://' + str(tmp_path / 'remote'))
    return source, output, descriptor, store


def test_public_bucket_only_gets_ciphertext_and_minimal_descriptor(bundle, tmp_path, keys):
    source, output, descriptor, store = bundle
    assert set(descriptor) == PUBLIC_FIELDS
    receipt = publish(output, store)
    assert len(list(store.root.rglob('*.*'))) == 2
    for remote in store.root.rglob('*'):
        if remote.is_file():
            assert b'never-publish-this-secret' not in remote.read_bytes()
            assert b'AGE-SECRET-KEY' not in remote.read_bytes()
    assert (store.root / descriptor['object_key']).read_bytes().startswith(AGE_HEADER)
    fetched = tmp_path / 'downloaded'
    fetch(store, receipt, fetched)
    restored = tmp_path / 'restored'
    report = extract(fetched, restored, keys[0]['identity_file'], str(AGE))
    assert report['verified'] and report['files'] == 3
    assert (restored / '.env').read_bytes() == (source / '.env').read_bytes()
    assert (restored / 'stream.sh').stat().st_mode & 0o100


def test_upload_failure_does_not_publish_committed_descriptor(bundle):
    _, output, descriptor, store = bundle

    class FailsReadback:
        uri = store.uri

        def put_verified(self, key, path, checksum):
            assert key.endswith('.age')
            raise ValueError('REMOTE_LAKE_CHECKSUM_MISMATCH')

    with pytest.raises(ValueError, match='CHECKSUM'):
        publish(output, FailsReadback())
    assert not list(store.root.rglob('*.json'))
    assert output.exists()
    assert publish(output, store)['ciphertext_sha256'] == descriptor['sha256']


def test_lost_upload_ack_resumes_same_ciphertext_and_object_key(bundle):
    _, output, descriptor, store = bundle

    class LostAck:
        uri = store.uri

        def put_verified(self, key, path, checksum):
            store.put_verified(key, path, checksum)
            raise TimeoutError()

    with pytest.raises(TimeoutError):
        publish(output, LostAck())
    assert not list(store.root.rglob('*.json'))
    first = publish(output, store)
    assert publish(output, store) == first
    assert len(list(store.root.rglob('*.age'))) == 1
    assert sha256(output / 'bundle.tar.gz.age') == descriptor['sha256']


@pytest.mark.parametrize('problem', ['plaintext', 'descriptor-extra', 'ciphertext-tamper'])
def test_rejects_accidental_plaintext_and_unapproved_public_fields(bundle, problem):
    _, output, descriptor, store = bundle
    if problem == 'plaintext':
        (output / 'bundle.tar.gz.age').write_bytes(b'API_TOKEN=plaintext')
    elif problem == 'ciphertext-tamper':
        with open(output / 'bundle.tar.gz.age', 'ab') as stream:
            stream.write(b'corrupt')
    else:
        save_json(output / 'descriptor.json', {**descriptor, 'env': 'secret'})
    with pytest.raises(ValueError):
        publish(output, store)
    assert not list(store.root.rglob('*.json')) and not list(store.root.rglob('*.age'))


def test_wrong_identity_and_existing_destination_never_overwrite(bundle, tmp_path, keys):
    _, output, _, _ = bundle
    with pytest.raises(ValueError, match='DECRYPTION'):
        extract(output, tmp_path / 'wrong', keys[1]['identity_file'], str(AGE))
    assert not (tmp_path / 'wrong').exists()
    target = tmp_path / 'already-there'
    target.mkdir()
    (target / 'keep').write_text('keep')
    with pytest.raises(ValueError, match='NEW_DIRECTORY'):
        extract(output, target, keys[0]['identity_file'], str(AGE))
    assert (target / 'keep').read_text() == 'keep'


def test_download_detects_remote_corruption_and_removes_incomplete_copy(bundle, tmp_path):
    _, output, descriptor, store = bundle
    receipt = publish(output, store)
    (store.root / descriptor['object_key']).write_bytes(b'broken remote')
    target = tmp_path / 'download'
    with pytest.raises(ValueError, match='CHECKSUM'):
        fetch(store, receipt, target)
    assert not target.exists()


def test_identity_is_never_packaged_and_recipient_must_be_public(tmp_path, keys):
    source = tmp_path / 'snapshot'
    source.mkdir()
    shutil.copyfile(keys[0]['identity_file'], source / 'accidental-key.txt')
    with pytest.raises(ValueError, match='IDENTITY_MUST_STAY_OFFSITE'):
        seal(source, tmp_path / 'out', keys[0]['recipients_file'], str(AGE))
    with pytest.raises(ValueError, match='PUBLIC_AGE'):
        seal(source, tmp_path / 'out', keys[0]['identity_file'], str(AGE))


def test_encryption_failure_cleans_partial_ciphertext_and_does_not_publish(bundle, tmp_path):
    source, _, _, store = bundle
    public = tmp_path / 'invalid-recipient'
    public.write_text('age1' + 'a' * 60 + '\n')
    with pytest.raises((RuntimeError, BrokenPipeError)):
        seal(source, tmp_path / 'incomplete', public, str(AGE))
    assert not (tmp_path / 'incomplete').exists()
    assert not list(store.root.rglob('*'))


def test_new_key_never_overwrites_existing_identity(tmp_path, keys):
    location = Path(keys[0]['identity_file']).parent
    before = sha256(location / 'identity.txt')
    with pytest.raises(ValueError, match='KEY_ALREADY_EXISTS'):
        keygen(location, str(KEYGEN))
    assert sha256(location / 'identity.txt') == before


@pytest.mark.parametrize('kind', ['traversal', 'symlink', 'duplicate', 'size'])
def test_decrypted_archive_rejects_unsafe_members(tmp_path, keys, kind):
    source = tmp_path / 'archive.tar.gz'
    with tarfile.open(source, 'w:gz') as archive:
        payload = b'{}'
        item = tarfile.TarInfo('../escape' if kind == 'traversal' else 'file')
        item.size = len(payload)
        if kind == 'symlink':
            item.type, item.linkname, item.size = tarfile.SYMTYPE, '/etc/passwd', 0
        archive.addfile(item, io.BytesIO(payload) if item.isfile() else None)
        if kind == 'duplicate':
            archive.addfile(item, io.BytesIO(payload))
    directory = tmp_path / 'sealed'
    directory.mkdir()
    subprocess.run([str(AGE), '-e', '-R', keys[0]['recipients_file'], '-o',
                    str(directory / 'bundle.tar.gz.age'), str(source)], check=True)
    checksum = sha256(directory / 'bundle.tar.gz.age')
    descriptor = {'schema_version': 1, 'backup_id': 'unsafe', 'object_key': 'backups/unsafe/' + checksum + '.tar.gz.age',
                  'bytes': (directory / 'bundle.tar.gz.age').stat().st_size, 'sha256': checksum,
                  'recipient_sha256': 'a' * 64, 'encryption': 'age', 'state': 'COMMITTED'}
    save_json(directory / 'descriptor.json', descriptor)
    with pytest.raises(ValueError):
        extract(directory, tmp_path / 'restored', keys[0]['identity_file'], str(AGE), max_bytes=1 if kind == 'size' else 1024)
    assert not (tmp_path / 'restored').exists() and not (tmp_path / 'escape').exists()


def test_capture_copy_resolves_only_symlinks_inside_selected_root(tmp_path):
    root = tmp_path / 'source'
    root.mkdir()
    (root / 'file').write_text('expected')
    (root / 'active').symlink_to('file')
    copy_source(root / 'active', tmp_path / 'copy', root)
    assert (tmp_path / 'copy').read_text() == 'expected'
    (root / 'bad').symlink_to('/etc/passwd')
    with pytest.raises(ValueError, match='ESCAPES'):
        copy_source(root / 'bad', tmp_path / 'bad-copy', root)


def test_offsets_helper_has_own_memory_budget_and_always_cleans_up(monkeypatch):
    from traffic_platform.backup_capture import kafka_offsets
    calls = []
    def failed(command, **kwargs):
        calls.append(command)
        raise TimeoutError('test timeout')
    monkeypatch.setattr('traffic_platform.backup_capture.run', failed)
    monkeypatch.setattr('traffic_platform.backup_capture.subprocess.run', lambda args, **kwargs: calls.append(args))
    with pytest.raises(TimeoutError):
        kafka_offsets('broker-id', 'pinned-image')
    assert calls[0][:2] == ['docker', 'run'] and '--memory' in calls[0]
    assert 'container:broker-id' in calls[0]
    assert calls[1][:3] == ['docker', 'rm', '-f']
    assert calls[1][-1].startswith('traffic-backup-offsets-')


@pytest.mark.parametrize('failure', ['capture', 'stop'])
def test_capture_failure_always_resumes_prior_writers_and_timer(monkeypatch, failure):
    config = load_config('config/backup-hf.json')
    capture = DockerCapture(config)
    objects = []
    for service in ['postgres', 'kafka', 'api']:
        objects.append({'Id': service, 'State': {'Status': 'running'},
                        'Config': {'Labels': {'com.docker.compose.service': service}}})
    monkeypatch.setattr(capture, 'containers', lambda: objects)
    monkeypatch.setattr('traffic_platform.backup_capture.active', lambda unit: unit in ('traffic-lake.timer', 'traffic-crawler.service'))
    calls = []

    def fake_run(command, **kwargs):
        calls.append(command)
        if command[:2] == ['docker', 'stop'] and failure == 'stop':
            raise RuntimeError('stop failed after stopping some writers')
        return ''

    monkeypatch.setattr('traffic_platform.backup_capture.run', fake_run)
    monkeypatch.setattr('traffic_platform.backup_capture.subprocess.run', lambda command, **kwargs: calls.append(command))
    with pytest.raises(RuntimeError):
        with capture.quiesce():
            raise RuntimeError('capture failed')
    assert ['docker', 'start', 'api'] in calls
    assert ['systemctl', 'start', 'traffic-crawler.service'] in calls
    assert ['systemctl', 'start', 'traffic-lake.timer'] in calls
    if failure == 'capture':
        assert calls.index(['docker', 'start', 'kafka']) < calls.index(['docker', 'start', 'api'])


def test_local_retention_never_deletes_unpublished_backup(tmp_path):
    for number in range(4):
        directory = tmp_path / f'sealed-{number}'
        directory.mkdir()
        if number != 0:
            save_json(directory / 'receipt.json', {'state': 'COMMITTED'})
    prune_local(tmp_path, 1)
    assert {p.name for p in tmp_path.iterdir()} == {'sealed-0', 'sealed-3'}


def test_retention_uses_snapshot_time_instead_of_random_uuid_order(tmp_path):
    for name, timestamp in [('sealed-zzz', 10), ('sealed-aaa', 20)]:
        path = tmp_path / name
        path.mkdir()
        save_json(path / 'receipt.json', {'state': 'COMMITTED'})
        save_json(path / 'descriptor.json', {})
        os.utime(path / 'descriptor.json', (timestamp, timestamp))
    prune_local(tmp_path, 1)
    assert [p.name for p in tmp_path.iterdir()] == ['sealed-aaa']


def test_resume_failure_does_not_skip_remaining_writers_and_timers(monkeypatch):
    config = load_config('config/backup-hf.json')
    capture = DockerCapture(config)
    monkeypatch.setattr(capture, 'containers', lambda: [
        {'Id': service, 'State': {'Status': 'running'},
         'Config': {'Labels': {'com.docker.compose.service': service}}} for service in ['postgres', 'kafka', 'api']])
    monkeypatch.setattr('traffic_platform.backup_capture.active', lambda unit: unit == 'traffic-lake.timer')
    calls = []

    def fake_run(command, **kwargs):
        calls.append(command)
        if command == ['docker', 'start', 'kafka']:
            raise RuntimeError('broker start failed')
        return ''

    monkeypatch.setattr('traffic_platform.backup_capture.run', fake_run)
    monkeypatch.setattr('traffic_platform.backup_capture.subprocess.run', lambda command, **kwargs: calls.append(command))
    with pytest.raises(RuntimeError, match='FAILED_TO_RESUME'):
        with capture.quiesce():
            pass
    assert ['docker', 'start', 'api'] in calls and ['systemctl', 'start', 'traffic-lake.timer'] in calls


def test_restart_discards_only_interrupted_encryption_and_preserves_sealed_pending(tmp_path):
    incomplete = tmp_path / ('sealed-' + '1' * 32)
    incomplete.mkdir()
    (incomplete / 'bundle.tar.gz.age.partial').write_bytes(b'incomplete')
    sealed = tmp_path / ('sealed-' + '2' * 32)
    sealed.mkdir()
    save_json(sealed / 'descriptor.json', {'state': 'sealed'})
    unrelated = tmp_path / 'sealed-operator-files'
    unrelated.mkdir()
    assert pending_bundles(tmp_path) == [sealed]
    assert not incomplete.exists() and unrelated.exists() and sealed.exists()


def test_low_disk_blocks_sealing_before_creating_output(bundle, tmp_path, keys, monkeypatch):
    source, _, _, _ = bundle
    usage = shutil.disk_usage(tmp_path)
    monkeypatch.setattr(shutil, 'disk_usage', lambda _: usage._replace(free=1024))
    with pytest.raises(ValueError, match='DISK_RESERVE'):
        seal(source, tmp_path / 'not-created', keys[0]['recipients_file'], str(AGE))
    assert not (tmp_path / 'not-created').exists()
