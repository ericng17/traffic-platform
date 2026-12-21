"""Encrypted HF backup commands; host capture works without database Python dependencies."""

import argparse
import fcntl
import json
import os
import re
import shutil
import subprocess
import tempfile
import uuid
from pathlib import Path

from .backup_bundle import extract, fetch, keygen, publish, recipients, safe_name, save_json, seal

# The helper has a 1 GiB cgroup. Bound native Xet buffers/concurrency explicitly;
# a successful small backup does not exercise the multi-gigabyte transfer path.
BACKUP_XET_ENV = {
    'HF_XET_HIGH_PERFORMANCE': '0',
    'HF_XET_FIXED_UPLOAD_CONCURRENCY': '2',
    'HF_XET_FIXED_DOWNLOAD_CONCURRENCY': '2',
    'HF_XET_DATA_MAX_CONCURRENT_FILE_INGESTION': '1',
    'HF_XET_DATA_MAX_CONCURRENT_FILE_DOWNLOADS': '1',
    'HF_XET_RECONSTRUCTION_DOWNLOAD_BUFFER_SIZE': '64mb',
    'HF_XET_RECONSTRUCTION_DOWNLOAD_BUFFER_PERFILE_SIZE': '16mb',
    'HF_XET_RECONSTRUCTION_DOWNLOAD_BUFFER_LIMIT': '128mb',
    'HF_XET_RECONSTRUCTION_MIN_RECONSTRUCTION_FETCH_SIZE': '16mb',
    'HF_XET_RECONSTRUCTION_MAX_RECONSTRUCTION_FETCH_SIZE': '64mb',
    'HF_XET_RECONSTRUCTION_MIN_PREFETCH_BUFFER': '32mb',
    'HF_XET_SHARD_CHUNK_INDEX_TABLE_MAX_SIZE': '1000000',
}


def load_config(path):
    value = json.loads(Path(path).read_text())
    if value['schema_version'] != 1 or not value['bucket_uri'].startswith('hf://buckets/'):
        raise ValueError('INVALID_OPERATIONAL_BACKUP_CONFIG')
    if len(value['bucket_uri'][len('hf://buckets/'):].split('/')) != 2:
        raise ValueError('BACKUP_BUCKET_MUST_IDENTIFY_ONE_BUCKET')
    safe_name(value['object_prefix'])
    for name in value['project_paths'] + value['required_project_paths']:
        safe_name(name)
    if value['min_free_bytes'] < 512 * 1024**2 or not 1 <= value['keep_local_committed'] <= 30:
        raise ValueError('INVALID_BACKUP_DISK_OR_RETENTION_CONFIG')
    timeout = value.get('upload_timeout_seconds', 1800)
    if type(timeout) is not int or not 30 <= timeout <= 3600:
        raise ValueError('INVALID_BACKUP_UPLOAD_TIMEOUT')
    return value


def upload_container(config, bundle=None):
    # Only ciphertext/descriptor are mounted. The upload process cannot read plaintext snapshots.
    name = 'traffic-backup-upload-' + uuid.uuid4().hex
    command = ['docker', 'run', '--rm', '--name', name, '--memory=1g', '--cpus=0.5', '--env', 'HF_TOKEN',
               '--env', 'HF_HUB_DISABLE_PROGRESS_BARS=1', '--env', 'HF_XET_CHUNK_CACHE_SIZE_BYTES=0',
               '--env', 'HF_XET_SHARD_CACHE_SIZE_LIMIT=67108864']
    for key, value in BACKUP_XET_ENV.items():
        command += ['--env', key + '=' + value]
    if bundle is not None:
        if shutil.disk_usage(bundle).free < 2 * (Path(bundle) / 'bundle.tar.gz.age').stat().st_size + 512 * 1024**2:
            raise ValueError('BACKUP_UPLOAD_READBACK_DISK_RESERVE_REQUIRED')
        command += ['--volume', str(Path(bundle).resolve()) + ':/backup:ro']
    command += ['--entrypoint', 'python', config['backup_image'], '-m', 'traffic_platform.backup_cli']
    command += ['publish', '--bundle', '/backup'] if bundle is not None else ['check-bucket']
    command += ['--bucket', config['bucket_uri']]
    if not os.environ.get('HF_TOKEN'):
        raise ValueError('BACKUP_UPLOAD_HF_TOKEN_REQUIRED')
    try:
        result = subprocess.check_output(command, text=True, stderr=subprocess.DEVNULL,
                                         timeout=config.get('upload_timeout_seconds', 1800))
    except subprocess.TimeoutExpired:
        subprocess.run(['docker', 'rm', '-f', name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        raise RuntimeError('BACKUP_UPLOAD_TIMEOUT_RETRY_SEALED_BUNDLE') from None
    except subprocess.CalledProcessError:
        raise RuntimeError('BACKUP_UPLOAD_FAILED_RETRY_SEALED_BUNDLE') from None
    return json.loads(result)


def capacity_status(config, work):
    """Conservative capacity estimate shared by the host monitor and backup preflight."""
    latest = Path(work) / 'latest.json'
    previous_bytes = json.loads(latest.read_text()).get('bytes', 0) if latest.exists() else 0
    required = max(config['min_free_bytes'], previous_bytes * 3 + 512 * 1024**2)
    capacity = Path(work) / 'capture-capacity.json'
    if capacity.exists():
        observed = json.loads(capacity.read_text())
        # Reserve both the plaintext capture and worst-case ciphertext before pausing writers.
        required = max(required, observed['source_bytes'] * 2 + observed['files'] * 4096 + 513 * 1024**2)
    free = shutil.disk_usage(work).free
    return {'free_bytes': free, 'required_bytes': required, 'sufficient': free >= required,
            'headroom_bytes': free - required}


def capture_preflight(config, work):
    """Check capacity before stopping writers; inner checks remain mandatory."""
    status = capacity_status(config, work)
    print(json.dumps({'backup_stage': 'capture_disk_preflight', 'free_bytes': status['free_bytes'],
                      'required_bytes': status['required_bytes']}), flush=True)
    if not status['sufficient']:
        raise ValueError('BACKUP_CAPTURE_PREFLIGHT_DISK_RESERVE_REQUIRED')


def prune_local(work, keep):
    complete = sorted([path for path in Path(work).glob('sealed-*') if (path / 'receipt.json').is_file()],
                      key=lambda p: (p / 'descriptor.json').stat().st_mtime_ns if (p / 'descriptor.json').exists()
                      else p.stat().st_mtime_ns, reverse=True)
    for directory in complete[keep:]:
        # A successful verified remote receipt is required before deleting this job's ciphertext.
        receipt = json.loads((directory / 'receipt.json').read_text())
        if receipt.get('state') == 'COMMITTED':
            shutil.rmtree(directory)


def pending_bundles(work):
    pending = []
    for directory in sorted(Path(work).glob('sealed-*')):
        if (not directory.is_dir() or directory.is_symlink()
                or not re.fullmatch(r'sealed-[0-9a-f]{32}', directory.name)):
            continue
        if (directory / 'receipt.json').exists():
            continue
        if not (directory / 'descriptor.json').exists():
            # Interrupted encryption has no remotely committed receipt and cannot be resumed.
            shutil.rmtree(directory)
        else:
            pending.append(directory)
    return pending


def run_backup(config):
    from .backup_capture import DockerCapture
    recipients(config['recipients_file'])
    if not os.environ.get('HF_TOKEN') or not Path(config['age_binary']).is_file():
        raise ValueError('BACKUP_HF_TOKEN_AND_AGE_BINARY_REQUIRED')
    work = Path(config['work_dir']).resolve()
    work.mkdir(parents=True, exist_ok=True, mode=0o700)
    with open(work / 'job.lock', 'a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError('BACKUP_ALREADY_RUNNING') from None
        upload_container(config)  # Check account/bucket access before pausing production writers.
        print(json.dumps({'backup_stage': 'preflight_passed'}), flush=True)
        # Resume only immutable sealed bundles; a failed transfer never forces a new snapshot/key.
        resumed = []
        for directory in pending_bundles(work):
            receipt = upload_container(config, directory)
            save_json(directory / 'receipt.json', receipt)
            save_json(work / 'latest.json', receipt)
            resumed.append(receipt)
        prune_local(work, config['keep_local_committed'])
        if resumed:
            # Finishing an existing immutable snapshot is the entire recovery job.
            # Never pause production for a second snapshot immediately after retry.
            return {'backup_id': resumed[-1]['backup_id'], 'state': 'COMMITTED', 'receipt': resumed[-1],
                    'writers_resumed': True, 'resumed_existing': True}
        for directory in work.glob('.capture-*'):
            if directory.is_dir() and not directory.is_symlink():
                shutil.rmtree(directory)
        capture_preflight(config, work)
        with tempfile.TemporaryDirectory(prefix='.capture-', dir=work) as temporary:
            source = Path(temporary) / 'snapshot'
            capture = DockerCapture(config).capture(source)
            print(json.dumps({'backup_stage': 'captured_writers_resumed'}), flush=True)
            captured_files = [path for path in source.rglob('*') if path.is_file()]
            save_json(work / 'capture-capacity.json', {
                'source_bytes': sum(path.stat().st_size for path in captured_files),
                'files': len(captured_files), 'captured_at': capture['captured_at']})
            identifier = uuid.uuid4().hex
            bundle = work / ('sealed-' + identifier)
            descriptor = seal(source, bundle, config['recipients_file'], config['age_binary'],
                              backup_id=identifier, prefix=config['object_prefix'])
            print(json.dumps({'backup_stage': 'sealed', 'backup_id': identifier,
                              'ciphertext_bytes': descriptor['bytes']}), flush=True)
            # State, counts and filenames stay local or inside the encrypted archive.
            save_json(work / 'last-capture.json', {'backup_id': identifier,
                      'captured_at': capture['captured_at'], 'state': 'SEALED'})
        receipt = upload_container(config, bundle)
        print(json.dumps({'backup_stage': 'remote_readback_verified', 'backup_id': descriptor['backup_id']}), flush=True)
        save_json(bundle / 'receipt.json', receipt)
        save_json(work / 'latest.json', receipt)
        prune_local(work, config['keep_local_committed'])
        return {'backup_id': descriptor['backup_id'], 'state': receipt['state'],
                'receipt': receipt, 'writers_resumed': True}


def arguments(parser):
    sub = parser.add_subparsers(dest='action', required=True)
    p = sub.add_parser('keygen', help='Generate decryption identity locally; never run on the backup VPS')
    p.add_argument('--directory', required=True)
    p.add_argument('--age-keygen', default='age-keygen')
    p = sub.add_parser('seal')
    p.add_argument('--source', required=True)
    p.add_argument('--bundle', required=True)
    p.add_argument('--recipients', required=True)
    p.add_argument('--age', default='age')
    for name in ['publish', 'fetch']:
        p = sub.add_parser(name)
        p.add_argument('--bundle', required=True)
        p.add_argument('--bucket', required=True)
        if name == 'fetch':
            p.add_argument('--receipt', required=True)
    p = sub.add_parser('check-bucket')
    p.add_argument('--bucket', required=True)
    p = sub.add_parser('extract')
    p.add_argument('--bundle', required=True)
    p.add_argument('--output', required=True)
    p.add_argument('--identity', required=True)
    p.add_argument('--age', default='age')
    p = sub.add_parser('run')
    p.add_argument('--config', default='config/backup-hf.json')


def command(args):
    os.umask(0o077)
    if args.action == 'keygen':
        result = keygen(args.directory, args.age_keygen)
    elif args.action == 'seal':
        result = seal(args.source, args.bundle, args.recipients, args.age)
    elif args.action == 'extract':
        result = extract(args.bundle, args.output, args.identity, args.age)
    elif args.action == 'run':
        result = run_backup(load_config(args.config))
    elif args.action == 'check-bucket':
        from huggingface_hub import HfApi
        if not args.bucket.startswith('hf://buckets/'):
            raise ValueError('BACKUP_REQUIRES_ONE_HF_BUCKET')
        info = HfApi().bucket_info(args.bucket[len('hf://buckets/'):])
        if info.private:
            raise ValueError('BACKUP_BUCKET_EXPECTED_PUBLIC')
        result = {'bucket_uri': args.bucket, 'public': True}
    else:
        from .lake_storage import ObjectStore
        if not args.bucket.startswith('hf://buckets/'):
            raise ValueError('PUBLIC_BACKUP_REQUIRES_HF_BUCKET')
        store = ObjectStore(args.bucket)
        result = publish(args.bundle, store) if args.action == 'publish' else fetch(
            store, json.loads(Path(args.receipt).read_text()), args.bundle)
    print(json.dumps(result))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    arguments(parser)
    command(parser.parse_args())


if __name__ == '__main__':
    main()
