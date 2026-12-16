import hashlib
from pathlib import Path
from types import SimpleNamespace

import pytest

from traffic_platform.lake_storage import ObjectStore


class Bucket:
    def __init__(self):
        self.files = {}
        self.calls = []
        self.fail_after = None
        self.corrupt = set()

    def get_bucket_paths_info(self, bucket, paths):
        self.calls.append(('info', len(paths)))
        return [SimpleNamespace(path=key) for key in paths if key in self.files]

    def batch_bucket_files(self, bucket, add):
        self.calls.append(('upload', len(add)))
        for index, (source, key) in enumerate(add):
            if index == self.fail_after:
                raise ConnectionError('lost response or partial operation')
            self.files[key] = Path(source).read_bytes()

    def download_bucket_files(self, bucket, files, raise_on_missing_files):
        self.calls.append(('download', len(files)))
        for metadata, target in files:
            target.write_bytes(b'corrupt' if metadata.path in self.corrupt else self.files[metadata.path])


def items(tmp_path, count=3):
    result = []
    for index in range(count):
        path = tmp_path / f'{index}.jpg'
        body = f'image-{index}'.encode()
        path.write_bytes(body)
        result.append((path.name, path, hashlib.sha256(body).hexdigest()))
    return result


def test_batch_uses_group_operations_and_retries_without_overwrite(tmp_path):
    api = Bucket()
    store = ObjectStore('hf://buckets/owner/images', api=api)
    rows = items(tmp_path, 32)
    assert all(error is None for error in store.put_many_verified(rows).values())
    assert api.calls.count(('upload', 32)) == 1
    assert api.calls.count(('download', 32)) == 1
    api.calls.clear()
    assert all(error is None for error in store.put_many_verified(rows).values())
    assert not any(name == 'upload' for name, _ in api.calls)


def test_partial_batch_only_acks_individually_verified_files(tmp_path):
    api = Bucket()
    api.fail_after = 1
    store = ObjectStore('hf://buckets/owner/images', api=api)
    rows = items(tmp_path)
    result = store.put_many_verified(rows)
    assert result[rows[0][0]] is None
    assert all(isinstance(result[key], ConnectionError) for key, _, _ in rows[1:])
    api.fail_after = None
    assert all(error is None for error in store.put_many_verified(rows).values())
    assert len(api.files) == 3


def test_collision_and_corrupt_readback_are_isolated(tmp_path):
    api = Bucket()
    rows = items(tmp_path)
    api.files[rows[0][0]] = b'other-content'
    api.corrupt.add(rows[1][0])
    result = ObjectStore('hf://buckets/owner/images', api=api).put_many_verified(rows)
    assert str(result[rows[0][0]]) == 'IMMUTABLE_REMOTE_OBJECT_COLLISION'
    assert str(result[rows[1][0]]) == 'REMOTE_LAKE_CHECKSUM_MISMATCH'
    assert result[rows[2][0]] is None
    assert api.files[rows[0][0]] == b'other-content'


def test_local_checksum_is_checked_before_any_upload(tmp_path):
    api = Bucket()
    rows = items(tmp_path)
    rows[0][1].write_bytes(b'changed')
    result = ObjectStore('hf://buckets/owner/images', api=api).put_many_verified(rows)
    assert str(result[rows[0][0]]) == 'LOCAL_LAKE_CHECKSUM_MISMATCH'
    assert rows[0][0] not in api.files
    assert result[rows[1][0]] is None


def test_metadata_error_cannot_mark_batch_verified(tmp_path):
    api = Bucket()
    api.get_bucket_paths_info = lambda *_: (_ for _ in ()).throw(TimeoutError())
    with pytest.raises(TimeoutError):
        ObjectStore('hf://buckets/owner/images', api=api).put_many_verified(items(tmp_path))
    assert api.files == {}


def test_missing_local_file_has_repairable_quarantine_code(tmp_path):
    api = Bucket()
    rows = items(tmp_path)
    rows[0][1].unlink()
    result = ObjectStore('hf://buckets/owner/images', api=api).put_many_verified(rows)
    assert str(result[rows[0][0]]) == 'MISSING_LOCAL_IMAGE'
    assert result[rows[1][0]] is None


def test_partial_download_disk_error_is_retryable_not_a_checksum_conflict(tmp_path):
    api = Bucket()
    rows = items(tmp_path)

    def partial(bucket, files, raise_on_missing_files):
        files[0][1].write_bytes(b'partial')
        raise OSError(28, 'No space left on device')

    api.download_bucket_files = partial
    result = ObjectStore('hf://buckets/owner/images', api=api).put_many_verified(rows)
    assert all(isinstance(error, OSError) for error in result.values())
    assert all('CHECKSUM' not in str(error) and 'COLLISION' not in str(error) for error in result.values())
