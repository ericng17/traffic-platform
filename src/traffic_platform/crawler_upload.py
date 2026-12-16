"""One isolated upload batch per child process; native Xet caches die with the batch."""

import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from types import SimpleNamespace

from .crawler_transport import retry_policy
from .lake_storage import ObjectStore


class TransferFailure(Exception):
    def __init__(self, code, status=None, retry_after=None):
        if not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]{0,99}', code):
            raise ValueError('UPLOAD_BATCH_ERROR_CODE_INVALID')
        super().__init__(code)
        self.safe_code = code
        self.response = SimpleNamespace(status_code=status, headers={'Retry-After': retry_after} if retry_after else {})


def encode_error(error):
    code, _, _ = retry_policy(error, 0, {'retry_base_seconds': 5, 'retry_max_seconds': 300})
    if isinstance(error, OSError) and (getattr(error, 'errno', None) == 28 or 'No space left on device' in str(error)):
        code = 'UPLOAD_TEMP_STORAGE_FULL'
    status = int(code[5:]) if re.fullmatch(r'HTTP_\d{3}', code) else None
    response = getattr(error, 'response', None)
    retry_after = (getattr(response, 'headers', {}) or {}).get('Retry-After')
    if retry_after and not re.fullmatch(r'[A-Za-z0-9,: +\-]{1,128}', str(retry_after)):
        retry_after = None
    return {'code': code, 'status': status, 'retry_after': retry_after}


class IsolatedUploader:
    def __init__(self, uri, timeout=180, temporary_root=None):
        self.uri, self.timeout, self.temporary_root = uri, timeout, temporary_root

    def put_many_verified(self, items):
        items = [(key, str(path), checksum) for key, path, checksum in items]
        if not items:
            return {}
        with tempfile.TemporaryDirectory(prefix='crawler-batch-', dir=self.temporary_root) as directory:
            home = Path(directory)
            (home / 'tmp').mkdir()
            environment = {**os.environ, 'HF_HOME': str(home / 'hf'), 'HF_XET_CACHE': str(home / 'xet'),
                           'TMPDIR': str(home / 'tmp'), 'HF_DEBUG': '0', 'HF_HUB_VERBOSITY': 'warning',
                           'HF_HUB_DISABLE_PROGRESS_BARS': '1', 'PYTHONUNBUFFERED': '1'}
            try:
                result = subprocess.run([sys.executable, '-m', 'traffic_platform.crawler_upload'],
                                        input=json.dumps({'uri': self.uri, 'items': items}), text=True,
                                        capture_output=True, env=environment, timeout=self.timeout)
            except subprocess.TimeoutExpired:
                # subprocess.run kills/waits for its child before raising; native threads
                # cannot survive the deadline and the directory is removed by this context.
                return {key: TransferFailure('UPLOAD_BATCH_TIMEOUT') for key, _, _ in items}
            if result.returncode:
                return {key: TransferFailure('UPLOAD_BATCH_PROCESS_FAILED') for key, _, _ in items}
            if len(result.stdout) > 1024**2:
                raise ValueError('UPLOAD_BATCH_RESULT_TOO_LARGE')
            encoded = json.loads(result.stdout)
            if set(encoded) != {key for key, _, _ in items}:
                raise ValueError('UPLOAD_BATCH_RESULT_KEYS_MISMATCH')
            return {key: None if value is None else TransferFailure(**value) for key, value in encoded.items()}

    def put_verified(self, key, path, checksum):
        error = self.put_many_verified([(key, path, checksum)])[key]
        if error is not None:
            raise error


def main():
    request = json.load(sys.stdin)
    uri, items = request['uri'], request['items']
    if uri.startswith('hf://buckets/'):
        import httpx
        from huggingface_hub import HfApi, set_client_factory
        set_client_factory(lambda: httpx.Client(timeout=httpx.Timeout(30, connect=10), follow_redirects=True))
        store = ObjectStore(uri, api=HfApi(token=os.environ.get('HF_TOKEN')))
    else:
        store = ObjectStore(uri)  # file:// backend for deterministic subprocess tests.
    try:
        results = store.put_many_verified(items)
    except Exception as error:
        results = dict.fromkeys((key for key, _, _ in items), error)
    print(json.dumps({key: None if error is None else encode_error(error) for key, error in results.items()}))


if __name__ == '__main__':
    main()
