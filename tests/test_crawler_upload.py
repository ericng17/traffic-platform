import hashlib
import json
from pathlib import Path
import subprocess

from traffic_platform.crawler_transport import retry_policy
from traffic_platform.crawler_upload import IsolatedUploader, encode_error


def test_each_subprocess_batch_cleans_its_native_cache_and_verifies_bytes(tmp_path):
    source = tmp_path / 'image.jpg'
    source.write_bytes(b'bytes-from-camera')
    checksum = hashlib.sha256(source.read_bytes()).hexdigest()
    temporary = tmp_path / 'temp'
    temporary.mkdir()
    uploader = IsolatedUploader('file://' + str(tmp_path / 'remote'), timeout=15, temporary_root=temporary)
    for index in range(5):
        key = f'image-{index}.jpg'
        assert uploader.put_many_verified([(key, source, checksum)]) == {key: None}
        assert list(temporary.iterdir()) == []
        assert (tmp_path / 'remote' / key).read_bytes() == source.read_bytes()


def test_worker_timeout_cleans_directory_and_keeps_pending_source(tmp_path, monkeypatch):
    source = tmp_path / 'image.jpg'
    source.write_bytes(b'pending')
    temporary = tmp_path / 'temp'
    temporary.mkdir()

    def timeout(command, **kwargs):
        cache = Path(kwargs['env']['HF_XET_CACHE'])
        cache.mkdir()
        (cache / 'native-cache').write_bytes(b'cache')
        raise subprocess.TimeoutExpired(command, 1)

    monkeypatch.setattr('traffic_platform.crawler_upload.subprocess.run', timeout)
    uploader = IsolatedUploader('file://' + str(tmp_path / 'remote'), timeout=1, temporary_root=temporary)
    result = uploader.put_many_verified([('key', source, hashlib.sha256(b'pending').hexdigest())])
    assert result['key'].safe_code == 'UPLOAD_BATCH_TIMEOUT'
    assert not retry_policy(result['key'], 0, {'retry_base_seconds': 5, 'retry_max_seconds': 300})[2]
    assert source.read_bytes() == b'pending' and list(temporary.iterdir()) == []


def test_worker_preserves_permanent_local_checksum_error(tmp_path):
    source = tmp_path / 'image.jpg'
    source.write_bytes(b'changed')
    result = IsolatedUploader('file://' + str(tmp_path / 'remote'), timeout=15).put_many_verified(
        [('key', source, hashlib.sha256(b'original').hexdigest())])
    code, _, permanent = retry_policy(result['key'], 0, {'retry_base_seconds': 5, 'retry_max_seconds': 300})
    assert code == 'LOCAL_LAKE_CHECKSUM_MISMATCH' and permanent
    assert source.exists()


def test_cross_process_error_report_contains_no_signed_url_or_token():
    error = ConnectionError('HTTP status client error (401 Unauthorized), https://example.test/?token=secret')
    payload = encode_error(error)
    assert payload['code'] == 'HTTP_401' and payload['status'] == 401
    assert 'secret' not in json.dumps(payload) and 'https' not in json.dumps(payload)
