"""Bounded, resumable GPU-to-HF backup. Never controls an inference process.

This module is also deployable as a standalone file on a GPU pod. Only the
backup supervisor owns its subprocess; the source ledger remains read-only.
"""

import argparse
import concurrent.futures
import fcntl
import hashlib
import json
import logging
import os
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
import tarfile
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path, PurePosixPath

LOG = logging.getLogger('traffic138.direct_backup')
HEX = re.compile(r'^[a-f0-9]{64}$')
REVISION = re.compile(r'^[a-f0-9]{40}$')
WEIGHTS_SHA = '097a040cb0a61f0d5e6836a890640b63c15b833b43d756261b5a6ad7745c4412'
PUBLIC_HEAD_FIELDS = {'schema_version', 'backup_id', 'bucket_uri', 'descriptor_key', 'descriptor_sha256',
                      'ciphertext_sha256', 'bytes', 'state', 'mode', 'shard', 'source_snapshot_at',
                      'verified_at', 'committed_rows', 'recipient_sha256'}


def clock():
    return datetime.now(timezone.utc).isoformat()


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)


def sha(path):
    digest = hashlib.sha256()
    with Path(path).open('rb') as source:
        for chunk in iter(lambda: source.read(4 * 1024**2), b''):
            digest.update(chunk)
    return digest.hexdigest()


def save(path, value):
    path = Path(path)
    temporary = path.with_name(path.name + f'.{os.getpid()}.partial')
    with temporary.open('w') as target:
        target.write(canonical(value) + '\n')
        target.flush()
        os.fsync(target.fileno())
    temporary.replace(path)


def read(path, default=None):
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return default


def require(condition, code):
    if not condition:
        raise ValueError(code)


def safe_error(error):
    """No exception message: SDK messages may contain signed URLs or tokens."""
    response = getattr(error, 'response', None)
    status = getattr(response, 'status_code', None)
    detail = str(error) if isinstance(error, ValueError) else ''
    internal = ':' + detail if re.fullmatch(r'[A-Z][A-Z0-9_]{0,120}', detail) else ''
    return type(error).__name__ + (f':HTTP_{status}' if isinstance(status, int) else internal)


def relative_path(value):
    path = PurePosixPath(value)
    require(bool(value) and not path.is_absolute() and '..' not in path.parts
            and '\\' not in value and path.as_posix() == value, 'UNSAFE_BACKUP_PATH')
    return value


@dataclass(frozen=True)
class Config:
    workdir: Path
    project_root: Path
    shard: int
    token_file: Path
    repository: str = 'ericng17/traffic-yolov8-138cam-inference'
    interval_seconds: int = 600
    cycle_timeout_seconds: int = 1800
    reserve_bytes: int = 2 * 1024**3
    verify_workers: int = 4
    destination: str = 'dataset'
    backup_bucket_uri: str = 'hf://buckets/ericng17/traffic-platform-backups'
    age_binary: Path = Path('/root/.config/traffic138-backup/age')
    recipients_file: Path = Path('/root/.config/traffic138-backup/recipients.txt')
    seed_revision: str = '274b6ea974852f43715bad4984854eb9b03e0d43'
    seed_path: str = 'audits/local-clean-20261218/full-verification.json'
    seed_sha256: str = '14ebf45f21e3f26d7633f47af30deef264ce0131a93c8708052bbd85c93ad17d'

    @property
    def source(self):
        return self.workdir / f'shard-{self.shard:02d}'

    @property
    def state(self):
        return self.workdir / '.hf-backup' / f'shard-{self.shard:02d}'

    @property
    def prefix(self):
        return f'runs/138cam-v2/shard-{self.shard:02d}'

    @property
    def receipt_prefix(self):
        return f'backups/direct-v1/shard-{self.shard:02d}'

    def validate(self):
        require(self.shard in (0, 1) and self.interval_seconds >= 60
                and self.cycle_timeout_seconds >= 60 and self.reserve_bytes >= 0
                and 1 <= self.verify_workers <= 16, 'INVALID_BACKUP_LIMITS')
        require(re.fullmatch(r'[\w.-]+/[\w.-]+', self.repository), 'INVALID_BACKUP_REPOSITORY')
        require(self.destination in ('dataset', 'encrypted_bucket'), 'INVALID_BACKUP_DESTINATION')
        if self.destination == 'encrypted_bucket':
            require(self.backup_bucket_uri == 'hf://buckets/ericng17/traffic-platform-backups',
                    'ENCRYPTED_BACKUP_BUCKET_SCOPE_REQUIRED')
            require(self.age_binary.is_file() and self.recipients_file.is_file(), 'AGE_PUBLIC_RECIPIENT_REQUIRED')
        require((self.source / 'checkpoint.sqlite').is_file() and self.project_root.is_dir(),
                'GPU_SOURCE_WORKSPACE_REQUIRED')
        require(not self.state.is_symlink() and not self.state.parent.is_symlink()
                and not self.source.is_symlink() and self.state.resolve() != self.source.resolve()
                and self.state.resolve().is_relative_to(self.workdir.resolve())
                and self.source.resolve() not in self.state.resolve().parents
                and self.state.resolve() not in self.source.resolve().parents, 'UNSAFE_BACKUP_STATE_ROOT')


@contextmanager
def lease(path):
    with Path(path).open('a') as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError('BACKUP_ALREADY_RUNNING') from None
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def selected(db):
    return [dict(zip(('batch_id', 'path', 'sha256', 'rows'), row)) for row in db.execute(
        'SELECT batch_id,path,sha256,rows FROM outputs ORDER BY batch_id')]


def consistent_checkpoint(source, destination):
    # One backup step takes a WAL read snapshot; paginated copies can restart
    # repeatedly under continuous inference writes. A separate supervisor bounds
    # the entire cycle without signalling or pausing the inference worker.
    with sqlite3.connect(source.resolve().as_uri() + '?mode=ro', uri=True, timeout=15) as src:
        require(src.execute('PRAGMA journal_mode').fetchone()[0] == 'wal', 'LIVE_BACKUP_REQUIRES_WAL')
        with sqlite3.connect(destination) as dst:
            src.backup(dst, pages=-1)


class Hub:
    def __init__(self, config):
        import httpx
        from huggingface_hub import HfApi
        from huggingface_hub.utils import build_hf_headers
        mode = config.token_file.stat()
        require(config.token_file.is_file() and not config.token_file.is_symlink()
                and mode.st_mode & 0o077 == 0 and mode.st_uid == os.getuid(), 'UNSAFE_HF_TOKEN_FILE')
        self.token = config.token_file.read_text().strip()
        require(bool(self.token), 'HF_WRITE_TOKEN_REQUIRED')
        self.config = config
        self.api = HfApi(token=self.token)
        self.client = httpx.Client(headers=build_hf_headers(token=self.token), follow_redirects=True,
                                   timeout=httpx.Timeout(60, connect=20),
                                   limits=httpx.Limits(max_connections=20, max_keepalive_connections=16))

    def close(self):
        self.client.close()

    def check(self):
        account = self.api.whoami()
        info = self.api.repo_info(self.config.repository, repo_type='dataset')
        require(account['name'] == self.config.repository.split('/')[0] and info.private,
                'BACKUP_REPOSITORY_MUST_BE_OWN_PRIVATE_DATASET')

    def url(self, path, revision):
        from huggingface_hub import hf_hub_url
        require(bool(REVISION.fullmatch(revision)), 'BACKUP_REQUIRES_PINNED_REVISION')
        return hf_hub_url(self.config.repository, path, repo_type='dataset', revision=revision)

    def bytes(self, path, revision, limit=16 * 1024**2):
        data = bytearray()
        with self.client.stream('GET', self.url(path, revision)) as response:
            response.raise_for_status()
            for chunk in response.iter_bytes(65536):
                data.extend(chunk)
                require(len(data) <= limit, 'BACKUP_METADATA_BYTE_CAP')
        return bytes(data)

    def metadata(self, names, revision):
        result = {}
        for offset in range(0, len(names), 200):
            for item in self.api.get_paths_info(self.config.repository, names[offset:offset + 200],
                                                repo_type='dataset', revision=revision):
                lfs = getattr(item, 'lfs', None)
                checksum = (lfs.get('sha256') if isinstance(lfs, dict) else getattr(lfs, 'sha256', None))
                result[item.path] = {'bytes': item.size, 'sha256': checksum}
        return result

    def upload(self, stage, names, prefix, rows):
        return self.api.upload_folder(
            repo_id=self.config.repository, repo_type='dataset', folder_path=stage, path_in_repo=prefix,
            allow_patterns=names,
            commit_message=f'Direct GPU snapshot shard {self.config.shard}: {rows} committed counts',
        ).oid

    def stream_verify(self, path, revision, checksum, expected_bytes):
        for attempt in range(4):
            try:
                digest, size = hashlib.sha256(), 0
                with self.client.stream('GET', self.url(path, revision)) as response:
                    response.raise_for_status()
                    for chunk in response.iter_bytes(1024**2):
                        size += len(chunk)
                        require(size <= expected_bytes, 'REMOTE_BACKUP_SIZE_MISMATCH')
                        digest.update(chunk)
                require(size == expected_bytes and digest.hexdigest() == checksum,
                        'REMOTE_BACKUP_CHECKSUM_MISMATCH')
                return
            except ValueError:
                raise
            except Exception as error:
                if attempt == 3:
                    raise
                headers = getattr(getattr(error, 'response', None), 'headers', {})
                try:
                    delay = max(2**attempt, min(120, float(headers.get('Retry-After', 0))))
                except (TypeError, ValueError):
                    delay = 2**attempt
                time.sleep(delay)

    def checkpoint(self, path, revision, checksum, expected_bytes, cache):
        from huggingface_hub import hf_hub_download
        target = Path(hf_hub_download(self.config.repository, path, repo_type='dataset', revision=revision,
                                     token=self.token, cache_dir=cache))
        require(target.stat().st_size == expected_bytes and sha(target) == checksum,
                'REMOTE_CHECKPOINT_CHECKSUM_MISMATCH')
        return target

    def publish_receipt(self, proof_path, receipt_path, snapshot_id):
        from huggingface_hub import CommitOperationAdd
        base = self.config.receipt_prefix
        operations = [
            CommitOperationAdd(path_in_repo=base + f'/proofs/{snapshot_id}.json', path_or_fileobj=proof_path),
            CommitOperationAdd(path_in_repo=base + '/latest.json', path_or_fileobj=receipt_path),
        ]
        return self.api.create_commit(repo_id=self.config.repository, repo_type='dataset', operations=operations,
                                      commit_message=f'Verified direct backup receipt shard {self.config.shard}').oid


def encryption_tools():
    try:
        # Standalone deployment: the same reviewed crypto module, copied next to this file.
        import backup_bundle_138 as module
    except ImportError:
        from traffic_platform import backup_bundle as module
    return module


class BucketHub(Hub):
    """Only ciphertext and minimal recovery receipts may leave this adapter."""
    def __init__(self, config):
        super().__init__(config)
        self.uri = config.backup_bucket_uri
        self.bucket = self.uri.removeprefix('hf://buckets/')
        self.observer = lambda *_: None

    def check(self):
        account = self.api.whoami()
        info = self.api.bucket_info(self.bucket)
        require(account['name'] == self.bucket.split('/')[0] and not info.private,
                'ENCRYPTED_BACKUP_REQUIRES_OWN_PUBLIC_BUCKET')

    def verified_download(self, key, target, checksum, expected_size=None):
        relative_path(key)
        entries = list(self.api.get_bucket_paths_info(self.bucket, [key]))
        require(len(entries) == 1, 'ENCRYPTED_BACKUP_OBJECT_MISSING')
        if expected_size is not None:
            require(entries[0].size == expected_size, 'ENCRYPTED_BACKUP_REMOTE_SIZE_MISMATCH')
        target = Path(target)
        target.parent.mkdir(parents=True, exist_ok=True)
        self.api.download_bucket_files(self.bucket, [(entries[0], target)], raise_on_missing_files=True)
        require(sha(target) == checksum, 'ENCRYPTED_BACKUP_READBACK_CHECKSUM_MISMATCH')
        return target

    def _readback(self, key, source, checksum):
        self.observer('verifying_encrypted_payload')
        require(shutil.disk_usage(self.config.state).free >= Path(source).stat().st_size
                + self.config.reserve_bytes, 'ENCRYPTED_READBACK_DISK_HEADROOM')
        path = self.config.state / 'bucket-readback' / 'object'
        self.verified_download(key, path, checksum, Path(source).stat().st_size)
        require(path.stat().st_size == Path(source).stat().st_size, 'ENCRYPTED_BACKUP_READBACK_SIZE_MISMATCH')
        path.unlink()

    def put_verified(self, key, source, checksum):
        tools = encryption_tools()
        require(sha(source) == checksum, 'LOCAL_ENCRYPTED_BACKUP_CHECKSUM_MISMATCH')
        # Prevent accidental plaintext uploads even if the adapter is misused.
        if str(key).endswith('.age'):
            with Path(source).open('rb') as stream:
                require(stream.read(len(tools.AGE_HEADER)) == tools.AGE_HEADER, 'ONLY_AGE_CIPHERTEXT_ALLOWED')
        else:
            tools.validate_descriptor(read(source))
        entries = list(self.api.get_bucket_paths_info(self.bucket, [relative_path(key)]))
        if not entries:
            self.observer('uploading_encrypted')
            self.api.batch_bucket_files(self.bucket, add=[(Path(source), key)])
        self._readback(key, source, checksum)

    def put_head(self, source):
        # Explicitly mutable discovery pointer; payload/descriptor objects remain immutable.
        key = f'inference138/v1/shard-{self.config.shard:02d}/latest.json'
        require(set(read(source)) == PUBLIC_HEAD_FIELDS, 'UNSAFE_PUBLIC_BACKUP_HEAD_FIELDS')
        self.api.batch_bucket_files(self.bucket, add=[(Path(source), key)])
        self._readback(key, source, sha(source))
        return key


class Backup:
    def __init__(self, config, hub):
        config.validate()
        self.config, self.hub = config, hub
        self.state, self.stage = config.state, config.state / 'stage'
        self.state.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.mutex = threading.Lock()
        self.status = {'schema_version': 1, 'mode': 'direct_gpu_to_hf', 'shard': config.shard,
                       'pid': os.getpid(), 'started_at': clock()}
        self.proofs = read(self.state / 'verification-state.json', {})
        self.last_saved = 0

    def phase(self, name, **fields):
        with self.mutex:
            self.status.update(phase=name, heartbeat_at=time.time(), **fields)
            save(self.state / 'status.json', self.status)

    def archive_sources(self):
        project = self.config.project_root.resolve()
        names = [p.relative_to(project).as_posix() for p in (project / 'src/traffic_platform').rglob('*.py')]
        names += ['pyproject.toml', 'uv.lock', 'config/inference-138.json', 'config/detector-138.json',
                  'config/cameras/cohort-138.json', 'config/cameras/roi-138.approved.json',
                  'scripts/inference/run_bucket_worker.sh']
        names += [p.relative_to(project).as_posix() for p in (project / 'incoming').glob('*prefetch*.py')]
        helper = project / 'incoming/hf_direct_backup_138.py'
        if helper.is_file():
            names.append(helper.relative_to(project).as_posix())
        crypto = project / 'incoming/backup_bundle_138.py'
        if crypto.is_file():
            names.append(crypto.relative_to(project).as_posix())
        artifact = self.stage / 'artifacts'
        artifact.mkdir()
        source_manifest = []
        total = 0
        with tarfile.open(artifact / 'runtime-source.tar.gz', 'w:gz') as archive:
            for name in sorted(set(names)):
                path = project / relative_path(name)
                require(path.is_file() and not path.is_symlink() and path.resolve().is_relative_to(project),
                        'UNSAFE_SOURCE_ARTIFACT')
                require(not any(part in ('.env', '.ssh', '.secrets', '.git', '.cache') for part in path.parts),
                        'SECRET_PATH_IN_SOURCE_ARTIFACT')
                total += path.stat().st_size
                require(total <= 64 * 1024**2, 'SOURCE_ARTIFACT_SIZE_CAP')
                source_manifest.append({'path': name, 'sha256': sha(path), 'bytes': path.stat().st_size})
                archive.add(path, arcname=name, recursive=False)
        save(artifact / 'source-manifest.json', {'schema_version': 1, 'files': source_manifest})
        weights = project / 'artifacts/yolo/best_counting.pt'
        require(sha(weights) == WEIGHTS_SHA, 'SOURCE_YOLO_WEIGHTS_MISMATCH')
        save(artifact / 'weights-reference.json', {
            'repo_id': 'ericng17/traffic-inference-backup', 'repo_type': 'dataset',
            'revision': '99f0d5c6bca1c88c1f6c04058b9a7caf49d849b1',
            'path': f'artifacts/models/{WEIGHTS_SHA}/best_counting.pt',
            'sha256': WEIGHTS_SHA, 'bytes': weights.stat().st_size,
        })

    def prepare(self):
        previous = read(self.stage / 'snapshot-manifest.json')
        if previous:
            require(previous.get('shard') == self.config.shard and len(previous.get('files', {})) <= 100000,
                    'PENDING_SNAPSHOT_SCOPE_MISMATCH')
            for name, checksum in previous['files'].items():
                path = self.stage / relative_path(name)
                require(path.is_file() and not path.is_symlink() and sha(path) == checksum,
                        'PENDING_SNAPSHOT_CHANGED')
            return previous
        # A partial capture has no committed manifest and is a duplicate of the
        # source, never a source workspace. A single fixed stage prevents leaks.
        if self.stage.exists():
            require(not self.stage.is_symlink() and self.stage.parent == self.state, 'UNSAFE_STAGE_CLEANUP')
            shutil.rmtree(self.stage)
        needed = 2 * (self.config.source / 'checkpoint.sqlite').stat().st_size + self.config.reserve_bytes
        require(shutil.disk_usage(self.state).free >= needed, 'BACKUP_DISK_HEADROOM_INSUFFICIENT')
        self.stage.mkdir(mode=0o700)
        self.phase('capturing', required_headroom_bytes=needed)
        checkpoint = self.stage / 'checkpoint.sqlite'
        consistent_checkpoint(self.config.source / 'checkpoint.sqlite', checkpoint)
        with sqlite3.connect(checkpoint.resolve().as_uri() + '?mode=ro&immutable=1', uri=True) as db:
            require(db.execute('PRAGMA quick_check').fetchone()[0] == 'ok', 'CHECKPOINT_INTEGRITY_FAILED')
            parts = selected(db)
            require(0 < len(parts) <= 100000, 'INVALID_COMMITTED_OUTPUT_COUNT')
            identity_rows = db.execute('SELECT value FROM identity').fetchall()
            require(len(identity_rows) == 1, 'CHECKPOINT_IDENTITY_REQUIRED')
            identity = identity_rows[0][0]
            states = dict(db.execute('SELECT status,COUNT(*) FROM images GROUP BY status'))
            state = {key: json.loads(value) for key, value in db.execute('SELECT key,value FROM state')}
        save(self.stage / 'committed_outputs.json', {'schema_version': 1, 'parts': parts})
        runtime = read(self.config.source / 'detector-runtime.json')
        require(isinstance(runtime, dict) and HEX.fullmatch(runtime.get('detector_id', '')),
                'DETECTOR_RUNTIME_ID_REQUIRED')
        save(self.stage / 'detector-runtime.json', runtime)
        save(self.stage / 'status.json', {'images': states, 'exported_images': sum(p['rows'] for p in parts),
                                        'last_hot_scan': state.get('last_hot_scan'),
                                        'last_full_scan': state.get('last_full_scan')})
        driver = read(self.config.source / 'execution-driver.json')
        if driver:
            save(self.stage / 'execution-driver.json', driver)
        for part in parts:
            name = relative_path(part['path'])
            require(re.fullmatch(r'counts/[a-f0-9]{64}\.parquet', name)
                    and HEX.fullmatch(part['sha256']) and part['rows'] > 0, 'INVALID_COMMITTED_PART')
            source, target = self.config.source / name, self.stage / name
            require(source.is_file() and not source.is_symlink() and sha(source) == part['sha256'],
                    'COMMITTED_PART_CHECKSUM_MISMATCH')
            target.parent.mkdir(exist_ok=True)
            os.link(source, target)  # Same volume, immutable committed count parts.
        self.archive_sources()
        files = {p.relative_to(self.stage).as_posix(): sha(p) for p in self.stage.rglob('*') if p.is_file()}
        snapshot = {'schema_version': 1, 'created_at': clock(), 'shard': self.config.shard,
                    'workspace_identity': identity, 'detector_id': runtime['detector_id'],
                    'source_image_states': states, 'committed_rows': sum(p['rows'] for p in parts), 'files': files}
        save(self.stage / 'snapshot-manifest.json', snapshot)
        return snapshot

    def seed(self):
        if self.proofs or not self.config.seed_revision:
            return
        self.phase('loading_verified_seed')
        try:
            raw = self.hub.bytes(self.config.seed_path, self.config.seed_revision)
            require(hashlib.sha256(raw).hexdigest() == self.config.seed_sha256, 'SEED_CHECKSUM_MISMATCH')
            report = json.loads(raw)
            require(report.get('passed') is True and report.get('repository') == self.config.repository,
                    'INVALID_VERIFIED_SEED')
            prefix = self.config.prefix + '/'
            for proof in report['files']:
                if proof.get('state') == 'VERIFIED' and proof['path'].startswith(prefix + 'counts/'):
                    name = relative_path(proof['path'][len(prefix):])
                    self.proofs[name] = {'sha256': proof['sha256'], 'bytes': proof['bytes'],
                                         'verified_at': report['finished_at'], 'revision': report['revision'],
                                         'method': 'pinned_verified_seed'}
            save(self.state / 'verification-state.json', self.proofs)
        except Exception as error:
            # Lack of a trusted seed causes full readback, never assumed success.
            self.proofs = {}
            LOG.warning('Seed unavailable; full count readback: %s', safe_error(error))

    def verify(self, snapshot, revision):
        expected = {**snapshot['files'], 'snapshot-manifest.json': sha(self.stage / 'snapshot-manifest.json')}
        names = [self.config.prefix + '/' + name for name in expected]
        metadata = self.hub.metadata(names, revision)
        for name in expected:
            info = metadata.get(self.config.prefix + '/' + name)
            require(info is not None and info['bytes'] == (self.stage / name).stat().st_size,
                    'REMOTE_SNAPSHOT_MEMBERSHIP_OR_SIZE_MISMATCH')
            if info.get('sha256'):
                require(info['sha256'] == expected[name], 'REMOTE_SNAPSHOT_LFS_CHECKSUM_MISMATCH')
        self.seed()
        fresh, reused, done = 0, 0, 0
        self.phase('verifying', files_total=len(expected), files_verified=0, snapshot_commit=revision)

        def verify_one(item):
            nonlocal fresh, reused, done
            name, checksum = item
            size = (self.stage / name).stat().st_size
            remote = self.config.prefix + '/' + name
            info = metadata[remote]
            old = self.proofs.get(name, {})
            cached = (name.startswith('counts/') and old.get('sha256') == checksum
                      and old.get('bytes') == size and info.get('sha256') == checksum)
            if not cached:
                self.hub.stream_verify(remote, revision, checksum, size)
            proof = {'sha256': checksum, 'bytes': size, 'verified_at': old.get('verified_at') if cached else clock(),
                     'revision': old.get('revision') if cached else revision,
                     'method': 'prior_readback_and_current_pinned_lfs_sha256' if cached else 'fresh_readback'}
            with self.mutex:
                self.proofs[name] = proof
                done += 1
                reused += int(cached)
                fresh += int(not cached)
                if time.monotonic() - self.last_saved >= 5 or done == len(expected) - 1:
                    self.status.update(files_verified=done, files_fresh=fresh, files_reused=reused,
                                       heartbeat_at=time.time())
                    save(self.state / 'verification-state.json', self.proofs)
                    save(self.state / 'status.json', self.status)
                    self.last_saved = time.monotonic()

        # Many small immutable count files stream concurrently without disk cache.
        items = [(k, v) for k, v in expected.items() if k != 'checkpoint.sqlite']
        with concurrent.futures.ThreadPoolExecutor(max_workers=self.config.verify_workers) as pool:
            list(pool.map(verify_one, items))
        self.phase('verifying_checkpoint', files_verified=done, files_total=len(expected))
        require(shutil.disk_usage(self.state).free >= expected_bytes(self.stage / 'checkpoint.sqlite')
                + self.config.reserve_bytes, 'CHECKPOINT_READBACK_DISK_HEADROOM')
        target = self.hub.checkpoint(self.config.prefix + '/checkpoint.sqlite', revision,
                                     expected['checkpoint.sqlite'], (self.stage / 'checkpoint.sqlite').stat().st_size,
                                     self.state / 'readback')
        with sqlite3.connect(target.resolve().as_uri() + '?mode=ro&immutable=1', uri=True) as db:
            require(db.execute('PRAGMA quick_check').fetchone()[0] == 'ok', 'REMOTE_CHECKPOINT_INTEGRITY_FAILED')
            require(selected(db) == read(self.stage / 'committed_outputs.json')['parts'],
                    'REMOTE_CHECKPOINT_OUTPUT_SELECTION_MISMATCH')
            require(db.execute('SELECT value FROM identity').fetchone()[0] == snapshot['workspace_identity'],
                    'REMOTE_CHECKPOINT_IDENTITY_MISMATCH')
        self.proofs['checkpoint.sqlite'] = {'sha256': expected['checkpoint.sqlite'],
                                            'bytes': target.stat().st_size, 'verified_at': clock(),
                                            'revision': revision, 'method': 'fresh_readback_sqlite_integrity'}
        save(self.state / 'verification-state.json', self.proofs)
        return {'files_readback_verified': len(expected), 'files_fresh_readback': fresh + 1,
                'files_reused_verified': reused, 'checkpoint_sha256': expected['checkpoint.sqlite']}

    def run(self):
        with lease(self.state / 'cycle.lock'):
            self.phase('checking_destination')
            self.hub.check()
            snapshot = self.prepare()
            if self.config.destination == 'encrypted_bucket':
                return self.run_encrypted(snapshot)
            manifest_sha = sha(self.stage / 'snapshot-manifest.json')
            uploaded = read(self.state / 'uploaded.json', {})
            if uploaded.get('manifest_sha256') == manifest_sha:
                revision = uploaded['snapshot_commit']
            else:
                self.phase('uploading', committed_rows=snapshot['committed_rows'], source_snapshot_at=snapshot['created_at'])
                revision = self.hub.upload(self.stage, list(snapshot['files']) + ['snapshot-manifest.json'],
                                           self.config.prefix, snapshot['committed_rows'])
                require(REVISION.fullmatch(revision), 'UPLOAD_MUST_RETURN_COMMIT_SHA')
                save(self.state / 'uploaded.json', {'manifest_sha256': manifest_sha, 'snapshot_commit': revision})
            verification = self.verify(snapshot, revision)
            receipt = {'schema_version': 1, 'mode': 'direct_gpu_to_hf', 'passed': True, 'private': True,
                       'repository': self.config.repository, 'shard': self.config.shard,
                       'snapshot_commit': revision, 'snapshot_manifest_sha256': manifest_sha,
                       'source_snapshot_at': snapshot['created_at'], 'verified_at': clock(),
                       'committed_rows': snapshot['committed_rows'],
                       'source_image_states': snapshot['source_image_states'],
                       'workspace_identity': snapshot['workspace_identity'], 'detector_id': snapshot['detector_id'],
                       'interval_seconds': self.config.interval_seconds, 'personal_machine_used_for_data': False,
                       'inference_processes_restarted': False, **verification}
            receipt_path = self.state / 'candidate-receipt.json'
            proof_path = self.state / 'candidate-proofs.json'
            save(receipt_path, receipt)
            save(proof_path, {'schema_version': 1, 'snapshot_commit': revision, 'manifest_sha256': manifest_sha,
                              'files': {name: self.proofs[name] for name in
                                        [*snapshot['files'], 'snapshot-manifest.json']}})
            self.phase('publishing_receipt')
            receipt_revision = self.hub.publish_receipt(proof_path, receipt_path, manifest_sha)
            for name, path in [('latest.json', receipt_path), (f'proofs/{manifest_sha}.json', proof_path)]:
                self.hub.stream_verify(self.config.receipt_prefix + '/' + name, receipt_revision,
                                       sha(path), path.stat().st_size)
            receipt['receipt_commit'] = receipt_revision
            save(self.state / 'last-success.json', receipt)
            # Only our duplicate stage/readback cache; the source is never pruned.
            for directory in [self.stage, self.state / 'readback', self.state / 'native-cache']:
                if directory.exists():
                    require(directory.parent == self.state and not directory.is_symlink(), 'UNSAFE_BACKUP_CACHE_CLEANUP')
                    shutil.rmtree(directory)
            (self.state / 'uploaded.json').unlink(missing_ok=True)
            self.phase('idle', last_verified_at=receipt['verified_at'], committed_rows=receipt['committed_rows'],
                       files_verified=receipt['files_readback_verified'])
            return receipt

    def run_encrypted(self, snapshot):
        tools = encryption_tools()
        manifest_sha = sha(self.stage / 'snapshot-manifest.json')
        # upload_folder's local metadata is derived cache, not part of the snapshot.
        cache = self.stage / '.cache'
        if cache.exists():
            require(not cache.is_symlink(), 'UNSAFE_UPLOAD_METADATA_CACHE')
            shutil.rmtree(cache)
        allowed = set(snapshot['files']) | {'snapshot-manifest.json'}
        present = {p.relative_to(self.stage).as_posix() for p in self.stage.rglob('*') if p.is_file()}
        require(present == allowed, 'ENCRYPTED_SNAPSHOT_UNEXPECTED_FILES')
        sealed = self.state / 'sealed'
        descriptor = read(sealed / 'descriptor.json')
        if descriptor:
            tools.validate_descriptor(descriptor)
            require(descriptor['backup_id'] == f'shard{self.config.shard:02d}-{manifest_sha}',
                    'SEALED_SNAPSHOT_IDENTITY_MISMATCH')
            require(sha(sealed / 'bundle.tar.gz.age') == descriptor['sha256'], 'SEALED_CIPHERTEXT_CHANGED')
        else:
            if sealed.exists():
                require(not sealed.is_symlink(), 'UNSAFE_SEALED_STAGE')
                shutil.rmtree(sealed)
            self.phase('encrypting', committed_rows=snapshot['committed_rows'],
                       source_snapshot_at=snapshot['created_at'], files_total=len(allowed),
                       files_verified=len(allowed))
            descriptor = tools.seal(self.stage, sealed, self.config.recipients_file,
                                    age=str(self.config.age_binary),
                                    backup_id=f'shard{self.config.shard:02d}-{manifest_sha}',
                                    prefix=f'inference138/v1/shard-{self.config.shard:02d}')
        self.hub.observer = lambda name: self.phase(name, encrypted_bytes=descriptor['bytes'])
        self.phase('uploading_encrypted', committed_rows=snapshot['committed_rows'],
                   source_snapshot_at=snapshot['created_at'], files_total=len(allowed),
                   files_verified=len(allowed), encrypted_bytes=descriptor['bytes'])
        public = tools.publish(sealed, self.hub)
        public.update(mode='encrypted_gpu_to_hf', shard=self.config.shard,
                      source_snapshot_at=snapshot['created_at'], verified_at=clock(),
                      committed_rows=snapshot['committed_rows'], recipient_sha256=descriptor['recipient_sha256'])
        public_path = self.state / 'public-receipt.json'
        save(public_path, public)
        self.phase('publishing_receipt')
        head = self.hub.put_head(public_path)
        receipt = {**public, 'mode': 'direct_gpu_to_hf', 'storage_mode': 'encrypted_bucket',
                   'passed': True, 'private': False, 'encrypted': True, 'encryption': 'age',
                   'receipt_key': head, 'snapshot_manifest_sha256': manifest_sha,
                   'workspace_identity': snapshot['workspace_identity'], 'detector_id': snapshot['detector_id'],
                   'source_image_states': snapshot['source_image_states'],
                   'files_checksum_verified': len(allowed), 'encrypted_readback_objects': 3,
                   'checkpoint_sha256': snapshot['files']['checkpoint.sqlite'],
                   'personal_machine_used_for_data': False, 'inference_processes_restarted': False,
                   'interval_seconds': self.config.interval_seconds}
        save(self.state / 'last-success.json', receipt)
        for directory in [self.stage, sealed, self.state / 'bucket-readback', self.state / 'native-cache',
                          self.state / 'readback']:
            if directory.exists():
                require(directory.parent == self.state and not directory.is_symlink(), 'UNSAFE_BACKUP_CACHE_CLEANUP')
                shutil.rmtree(directory)
        (self.state / 'uploaded.json').unlink(missing_ok=True)
        self.phase('idle', last_verified_at=receipt['verified_at'], committed_rows=receipt['committed_rows'],
                   files_verified=len(allowed), encrypted_readback_objects=3)
        return receipt


def expected_bytes(path):
    return Path(path).stat().st_size


def cycle(config):
    hub = BucketHub(config) if config.destination == 'encrypted_bucket' else Hub(config)
    backup = None
    try:
        backup = Backup(config, hub)
        return backup.run()
    except Exception as error:
        if backup:
            backup.phase('error', error=safe_error(error))
        raise
    finally:
        hub.close()


def stop_child(child):
    if child.poll() is None:
        os.killpg(child.pid, signal.SIGTERM)
        try:
            child.wait(timeout=15)
        except subprocess.TimeoutExpired:
            os.killpg(child.pid, signal.SIGKILL)
            child.wait(timeout=10)


def watch(config, config_path):
    config.validate()
    config.state.mkdir(parents=True, exist_ok=True, mode=0o700)
    stopping = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stopping.set())
    with lease(config.state / 'supervisor.lock'):
        failures, next_run = 0, time.time()
        status = {'schema_version': 1, 'mode': 'direct_gpu_to_hf', 'shard': config.shard,
                  'pid': os.getpid(), 'enabled': True, 'interval_seconds': config.interval_seconds}
        while not stopping.is_set():
            status.update(heartbeat_at=time.time(), phase='sleeping', next_run_at=next_run)
            save(config.state / 'supervisor.json', status)
            if time.time() < next_run:
                stopping.wait(min(5, next_run - time.time()))
                continue
            command = [sys.executable, '-u', str(Path(__file__).resolve()), 'cycle', '--config', str(config_path)]
            child = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                     stderr=subprocess.DEVNULL, start_new_session=True)
            started = time.monotonic()
            timed_out = False
            try:
                while child.poll() is None and not stopping.is_set():
                    status.update(phase='running', child_pid=child.pid, heartbeat_at=time.time())
                    save(config.state / 'supervisor.json', status)
                    if time.monotonic() - started > config.cycle_timeout_seconds:
                        timed_out = True
                        stop_child(child)
                        break
                    stopping.wait(5)
            finally:
                stop_child(child)
            if stopping.is_set():
                break
            code = child.returncode
            status.update(last_exit_code=code, child_pid=None, timed_out=timed_out)
            if code == 0 and not timed_out:
                failures = 0
                # Cadence is measured between cycle starts, with no overlapping
                # subprocesses. A slow/retried cycle never spawns a second owner.
                next_run = time.time() + max(0, config.interval_seconds - (time.monotonic() - started))
            else:
                failures += 1
                next_run = time.time() + min(300, 15 * 2**min(failures, 5))
                if timed_out or read(config.state / 'status.json', {}).get('phase') != 'error':
                    save(config.state / 'status.json', {'phase': 'error',
                                                        'error': 'BACKUP_CYCLE_TIMEOUT' if timed_out
                                                        else 'BACKUP_CHILD_FAILED',
                                                        'heartbeat_at': time.time(), 'shard': config.shard})
        status.update(enabled=False, phase='stopped', heartbeat_at=time.time())
        save(config.state / 'supervisor.json', status)


def load_config(path):
    value = json.loads(Path(path).read_text())
    value.pop('schema_version', None)
    for name in ('workdir', 'project_root', 'token_file', 'age_binary', 'recipients_file'):
        if name in value:
            value[name] = Path(value[name]).resolve()
    return Config(**value)


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['watch', 'cycle'])
    parser.add_argument('--config', required=True, type=Path)
    args = parser.parse_args()
    config = load_config(args.config)
    config.validate()
    config.state.mkdir(parents=True, exist_ok=True, mode=0o700)
    # Credentials are read explicitly from a root-only file, never inherited by inference.
    os.environ.update(HF_HOME=str(config.state / 'native-cache'), HF_HUB_DISABLE_PROGRESS_BARS='1',
                      HF_XET_CACHE=str(config.state / 'native-cache/xet'), HF_XET_CHUNK_CACHE_SIZE_BYTES='0',
                      HF_XET_SHARD_CACHE_SIZE_LIMIT=str(64 * 1024**2), HF_XET_NUM_CONCURRENT_RANGE_GETS='4',
                      OMP_NUM_THREADS='1', TOKENIZERS_PARALLELISM='false')
    handler = RotatingFileHandler(config.state / (args.command + '.log'), maxBytes=2 * 1024**2, backupCount=2)
    handler.setFormatter(logging.Formatter('%(asctime)s %(levelname)s %(message)s'))
    LOG.addHandler(handler)
    LOG.setLevel(logging.INFO)
    try:
        if args.command == 'watch':
            watch(config, args.config.resolve())
        else:
            result = cycle(config)
            LOG.info('Verified %s rows at %s', result['committed_rows'],
                     result.get('snapshot_commit', result.get('descriptor_key')))
    except Exception as error:
        LOG.error('Backup failed: %s', safe_error(error))
        raise SystemExit(1) from None


if __name__ == '__main__':
    main()
