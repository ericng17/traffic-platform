"""Encrypted operational backup bundles. Only ciphertext and a minimal receipt may be public."""

import hashlib
import json
import os
import re
import shutil
import subprocess
import tarfile
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath

AGE_HEADER = b'age-encryption.org/v1\n'
PUBLIC_FIELDS = {'schema_version', 'backup_id', 'object_key', 'bytes', 'sha256', 'encryption',
                 'recipient_sha256', 'state'}


def sha256(path):
    result = hashlib.sha256()
    with open(path, 'rb') as source:
        for block in iter(lambda: source.read(1024 * 1024), b''):
            result.update(block)
    return result.hexdigest()


def save_json(path, value):
    path = Path(path)
    temporary = path.with_suffix(path.suffix + '.partial')
    with open(temporary, 'w', opener=lambda p, f: os.open(p, f, 0o600)) as output:
        json.dump(value, output, sort_keys=True, indent=2, allow_nan=False)
        output.write('\n')
        output.flush()
        os.fsync(output.fileno())
    os.replace(temporary, path)
    fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def safe_name(value):
    path = PurePosixPath(value)
    if (not value or path.is_absolute() or '\\' in value or any(p in ('', '.', '..') for p in value.split('/'))):
        raise ValueError('UNSAFE_BACKUP_PATH')
    return value


def recipients(path):
    lines = [s.strip() for s in Path(path).read_text().splitlines() if s.strip() and not s.startswith('#')]
    # Native public recipients only: never accept identities, plugins, passphrases or shell arguments.
    if not lines or any(not re.fullmatch(r'age1[a-z0-9]{50,4096}', line) for line in lines):
        raise ValueError('BACKUP_REQUIRES_PUBLIC_AGE_RECIPIENTS')
    return lines


def keygen(directory, executable='age-keygen'):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    identity, public = directory / 'identity.txt', directory / 'recipients.txt'
    if identity.exists() or public.exists():
        raise ValueError('BACKUP_KEY_ALREADY_EXISTS')
    subprocess.run([executable, '-o', str(identity)], check=True, stdout=subprocess.DEVNULL,
                   stderr=subprocess.DEVNULL)
    os.chmod(identity, 0o600)
    with open(public, 'xb') as output:
        subprocess.run([executable, '-y', str(identity)], check=True, stdout=output, stderr=subprocess.DEVNULL)
    os.chmod(public, 0o600)
    recipients(public)
    return {'identity_file': str(identity), 'recipients_file': str(public), 'recipient_sha256': sha256(public)}


def seal(source, output, recipient_file, age='age', backup_id=None, prefix='operational/v1'):
    source, output = Path(source).resolve(), Path(output).resolve()
    recipients(recipient_file)
    safe_name(prefix)
    backup_id = backup_id or datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ-') + uuid.uuid4().hex
    if not re.fullmatch(r'[A-Za-z0-9_-]{1,100}', backup_id):
        raise ValueError('INVALID_BACKUP_ID')
    if output == source or source in output.parents:
        raise ValueError('BACKUP_OUTPUT_MUST_BE_OUTSIDE_SOURCE')
    if output.exists():
        raise ValueError('BACKUP_OUTPUT_EXISTS')
    files = []
    for path in sorted(source.rglob('*')):
        if path.is_symlink():
            raise ValueError('BACKUP_SOURCE_SYMLINK_REQUIRES_CAPTURE_RESOLUTION')
        if not path.is_file():
            continue
        relative = safe_name(path.relative_to(source).as_posix())
        if relative == 'manifest.json':
            raise ValueError('RESERVED_BACKUP_MANIFEST_PATH')
        with open(path, 'rb') as stream:
            if any(line.startswith(b'AGE-SECRET-KEY') for line in stream.read(16384).splitlines()):
                raise ValueError('BACKUP_IDENTITY_MUST_STAY_OFFSITE')
        files.append({'path': relative, 'bytes': path.stat().st_size, 'sha256': sha256(path),
                      'executable': bool(path.stat().st_mode & 0o100)})
    if not files:
        raise ValueError('EMPTY_BACKUP_SOURCE')
    output.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    required = sum(r['bytes'] for r in files) + len(files) * 4096 + 513 * 1024**2
    if shutil.disk_usage(output.parent).free < required:
        raise ValueError('BACKUP_ENCRYPTION_DISK_RESERVE_REQUIRED')
    output.mkdir(parents=True, mode=0o700)
    ciphertext = output / 'bundle.tar.gz.age'
    temporary = output / 'bundle.tar.gz.age.partial'
    try:
        # A compressed tar is piped directly into age; no plaintext tar archive is left on disk.
        process = subprocess.Popen([age, '--encrypt', '-R', str(recipient_file), '-o', str(temporary)],
                                   stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            with tarfile.open(fileobj=process.stdin, mode='w|gz') as archive:
                manifest = {'schema_version': 1, 'backup_id': backup_id, 'files': files}
                import io
                payload = json.dumps(manifest, sort_keys=True).encode()
                header = tarfile.TarInfo('manifest.json')
                header.size, header.mode = len(payload), 0o600
                archive.addfile(header, io.BytesIO(payload))
                for record in files:
                    path = source / record['path']
                    if sha256(path) != record['sha256']:
                        raise ValueError('BACKUP_SOURCE_CHANGED_DURING_SEAL')
                    archive.add(path, arcname=record['path'], recursive=False)
                    if sha256(path) != record['sha256']:
                        raise ValueError('BACKUP_SOURCE_CHANGED_DURING_SEAL')
            process.stdin.close()
            if process.wait() != 0:
                raise RuntimeError('BACKUP_ENCRYPTION_FAILED')
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
        with open(temporary, 'rb') as stream:
            if stream.read(len(AGE_HEADER)) != AGE_HEADER:
                raise ValueError('BACKUP_CIPHERTEXT_HEADER_INVALID')
        with open(temporary, 'rb') as stream:
            os.fsync(stream.fileno())
        os.replace(temporary, ciphertext)
        checksum = sha256(ciphertext)
        descriptor = {'schema_version': 1, 'backup_id': backup_id,
                      'object_key': f'{prefix}/{backup_id}/{checksum}.tar.gz.age',
                      'bytes': ciphertext.stat().st_size, 'sha256': checksum, 'encryption': 'age',
                      'recipient_sha256': sha256(recipient_file), 'state': 'COMMITTED'}
        save_json(output / 'descriptor.json', descriptor)
        return descriptor
    except BaseException:
        shutil.rmtree(output)
        raise


def validate_descriptor(value):
    if (set(value) != PUBLIC_FIELDS or value['schema_version'] != 1 or value['encryption'] != 'age'
            or value['state'] != 'COMMITTED' or not re.fullmatch(r'[A-Za-z0-9_-]{1,100}', value['backup_id'])
            or not re.fullmatch(r'[0-9a-f]{64}', value['sha256'])
            or not re.fullmatch(r'[0-9a-f]{64}', value['recipient_sha256'])
            or type(value['bytes']) is not int or value['bytes'] <= len(AGE_HEADER)):
        raise ValueError('INVALID_ENCRYPTED_BACKUP_DESCRIPTOR')
    safe_name(value['object_key'])
    if not value['object_key'].endswith('/' + value['backup_id'] + '/' + value['sha256'] + '.tar.gz.age'):
        raise ValueError('BACKUP_OBJECT_KEY_CHECKSUM_MISMATCH')
    return value


def publish(directory, store):
    directory = Path(directory)
    descriptor = validate_descriptor(json.loads((directory / 'descriptor.json').read_text()))
    ciphertext = directory / 'bundle.tar.gz.age'
    with open(ciphertext, 'rb') as source:
        header = source.read(len(AGE_HEADER))
    if (header != AGE_HEADER or ciphertext.stat().st_size != descriptor['bytes']
            or sha256(ciphertext) != descriptor['sha256']):
        raise ValueError('BACKUP_CIPHERTEXT_CHECKSUM_MISMATCH')
    store.put_verified(descriptor['object_key'], ciphertext, descriptor['sha256'])
    descriptor_sha = sha256(directory / 'descriptor.json')
    key = descriptor['object_key'].rsplit('/', 1)[0] + '/' + descriptor_sha + '.json'
    # The public COMMITTED receipt is the last object written, after ciphertext readback succeeds.
    store.put_verified(key, directory / 'descriptor.json', descriptor_sha)
    return {'schema_version': 1, 'backup_id': descriptor['backup_id'], 'bucket_uri': store.uri,
            'descriptor_key': key, 'descriptor_sha256': descriptor_sha,
            'ciphertext_sha256': descriptor['sha256'], 'bytes': descriptor['bytes'], 'state': 'COMMITTED'}


def fetch(store, receipt, directory):
    directory = Path(directory)
    directory.mkdir(parents=True, mode=0o700, exist_ok=False)
    try:
        if receipt['bucket_uri'] != store.uri:
            raise ValueError('BACKUP_RECEIPT_BUCKET_MISMATCH')
        path = directory / 'descriptor.json'
        store.verified_download(receipt['descriptor_key'], path, receipt['descriptor_sha256'])
        descriptor = validate_descriptor(json.loads(path.read_text()))
        if descriptor['backup_id'] != receipt['backup_id'] or descriptor['sha256'] != receipt['ciphertext_sha256']:
            raise ValueError('BACKUP_RECEIPT_IDENTITY_MISMATCH')
        store.verified_download(descriptor['object_key'], directory / 'bundle.tar.gz.age', descriptor['sha256'])
        if (directory / 'bundle.tar.gz.age').stat().st_size != descriptor['bytes']:
            raise ValueError('BACKUP_DOWNLOAD_SIZE_MISMATCH')
        return descriptor
    except BaseException:
        shutil.rmtree(directory)
        raise


def extract(directory, target, identity, age='age', max_bytes=32 * 1024**3):
    directory, target = Path(directory), Path(target).resolve()
    descriptor = validate_descriptor(json.loads((directory / 'descriptor.json').read_text()))
    if sha256(directory / 'bundle.tar.gz.age') != descriptor['sha256']:
        raise ValueError('BACKUP_CIPHERTEXT_CHECKSUM_MISMATCH')
    if target.exists():
        raise ValueError('RESTORE_REQUIRES_NEW_DIRECTORY')
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=target.parent, prefix='.restore-') as temporary:
        temporary = Path(temporary)
        plain = temporary / 'bundle.tar.gz'
        try:
            subprocess.run([age, '--decrypt', '-i', str(identity), '-o', str(plain),
                            str(directory / 'bundle.tar.gz.age')], check=True,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        except subprocess.CalledProcessError:
            raise ValueError('BACKUP_DECRYPTION_FAILED') from None
        content = temporary / 'content'
        content.mkdir(mode=0o700)
        with tarfile.open(plain) as archive:
            members, names, total = [], set(), 0
            for member in archive:
                safe_name(member.name)
                total += member.size
                if (not member.isfile() or member.name in names or total > max_bytes or len(names) >= 200000):
                    raise ValueError('UNSAFE_OR_OVERSIZED_BACKUP_ARCHIVE')
                names.add(member.name)
                members.append(member)
            manifest_member = next((m for m in members if m.name == 'manifest.json'), None)
            if manifest_member is None or manifest_member.size > 32 * 1024**2:
                raise ValueError('BACKUP_MANIFEST_MISSING_OR_OVERSIZED')
            manifest = json.load(archive.extractfile(manifest_member))
            if manifest['schema_version'] != 1 or manifest['backup_id'] != descriptor['backup_id']:
                raise ValueError('BACKUP_MANIFEST_IDENTITY_MISMATCH')
            records = manifest['files']
            expected = {safe_name(r['path']) for r in records}
            if len(expected) != len(records) or expected | {'manifest.json'} != names:
                raise ValueError('BACKUP_MANIFEST_MEMBERS_MISMATCH')
            archive.extractall(content, members=members, filter='data')
        for record in records:
            path = content / record['path']
            if path.stat().st_size != record['bytes'] or sha256(path) != record['sha256']:
                raise ValueError('BACKUP_PLAINTEXT_CHECKSUM_MISMATCH')
            os.chmod(path, 0o700 if record.get('executable') else 0o600)
        os.rename(content, target)
    return {'backup_id': descriptor['backup_id'], 'files': len(records), 'bytes': total,
            'verified': True, 'directory': str(target)}
