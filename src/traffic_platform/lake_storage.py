"""Immutable object I/O. Upload success is insufficient: every object is read back and hashed."""

import os
import shutil
import tempfile
from pathlib import Path, PurePosixPath

from .sources import sha256_file


def safe_key(key):
    if not key or key.startswith('/') or any(p in ('..', '.', '') for p in key.split('/')) or '\\' in key:
        raise ValueError('UNSAFE_LAKE_OBJECT_KEY')
    return str(PurePosixPath(key))


class ObjectStore:
    def __init__(self, uri, api=None):
        self.uri = uri.rstrip('/')
        if self.uri.startswith('hf://buckets/'):
            self.bucket = self.uri[len('hf://buckets/'):]
            if len(self.bucket.split('/')) != 2:
                raise ValueError('LAKE_BUCKET_URI_MUST_IDENTIFY_ONE_BUCKET')
            if api is None:
                from huggingface_hub import HfApi
                api = HfApi()
            self.api = api
            self.root = None
        elif self.uri.startswith('file://'):
            self.root = Path(self.uri[len('file://'):]).resolve()
            self.root.mkdir(parents=True, exist_ok=True)
        else:
            raise ValueError('LAKE_BUCKET_URI_REQUIRES_HF_BUCKET_OR_FILE_TEST_BACKEND')

    def download(self, key, target):
        key = safe_key(key)
        target = Path(target)
        target.parent.mkdir(parents=True, exist_ok=True)
        if self.root is not None:
            shutil.copyfile(self.root / key, target)
        else:
            from huggingface_hub.errors import EntryNotFoundError
            try:
                self.api.download_bucket_files(self.bucket, [(key, target)], raise_on_missing_files=True)
            except EntryNotFoundError as error:
                raise FileNotFoundError(key) from error
        return target

    def verified_download(self, key, target, checksum):
        self.download(key, target)
        if sha256_file(target) != checksum:
            raise ValueError('REMOTE_LAKE_CHECKSUM_MISMATCH')
        return Path(target)

    def put_many_verified(self, items):
        """Batch transport, per-object verification. A batch is never an atomic receipt.

        Return key -> None or exception. Existing keys are downloaded and checked before
        any upload; existing bytes are never deliberately replaced. The caller must still
        enforce one owner per immutable namespace (HF has no conditional-create primitive).
        """
        if self.root is not None:
            results = {}
            for key, path, checksum in items:
                try:
                    self.put_verified(key, path, checksum)
                    results[key] = None
                except Exception as error:
                    results[key] = error
            return results
        sources, results = {}, {}
        for key, path, checksum in items:
            key = safe_key(key)
            if key in sources:
                raise ValueError('DUPLICATE_BATCH_OBJECT_KEY')
            try:
                if not Path(path).is_file():
                    raise ValueError('MISSING_LOCAL_IMAGE')
                if sha256_file(path) != checksum:
                    raise ValueError('LOCAL_LAKE_CHECKSUM_MISMATCH')
                sources[key] = (Path(path), checksum)
            except Exception as error:
                results[key] = error
        if not sources:
            return results
        with tempfile.TemporaryDirectory(prefix='lake-batch-verify-') as directory:
            probes = {key: Path(directory) / str(index) for index, key in enumerate(sources)}
            existing = {item.path: item for item in self.api.get_bucket_paths_info(self.bucket, list(sources))}

            def readback(metadata, collision=False, failure=None):
                problem = failure
                try:
                    self.api.download_bucket_files(
                        self.bucket, [(item, probes[key]) for key, item in metadata.items()],
                        raise_on_missing_files=True)
                except Exception as error:
                    problem = error
                for key in metadata:
                    if not probes[key].is_file():
                        results[key] = problem or FileNotFoundError(key)
                    elif sha256_file(probes[key]) != sources[key][1]:
                        # A failed SDK download can leave a partial file. That is a
                        # transport failure, not evidence that remote bytes conflict.
                        results[key] = problem or ValueError('IMMUTABLE_REMOTE_OBJECT_COLLISION' if collision
                                                             else 'REMOTE_LAKE_CHECKSUM_MISMATCH')
                    else:
                        results[key] = None

            if existing:
                readback(existing, collision=True)
            missing = [key for key in sources if key not in existing]
            if missing:
                problem = None
                try:
                    self.api.batch_bucket_files(self.bucket, add=[(sources[key][0], key) for key in missing])
                except Exception as error:
                    # HF may have applied a subset, or lost its response after applying all.
                    problem = error
                try:
                    metadata = {item.path: item for item in self.api.get_bucket_paths_info(self.bucket, missing)}
                except Exception as error:
                    metadata, problem = {}, error
                for key in missing:
                    if key not in metadata:
                        results[key] = problem or FileNotFoundError(key)
                if metadata:
                    readback(metadata, failure=problem)
        return results

    def put_verified(self, key, source, checksum):
        key = safe_key(key)
        source = Path(source)
        if sha256_file(source) != checksum:
            raise ValueError('LOCAL_LAKE_CHECKSUM_MISMATCH')
        # Never overwrite an existing object of a different content.
        with tempfile.TemporaryDirectory(prefix='lake-verify-') as directory:
            probe = Path(directory) / 'object'
            missing = False
            try:
                self.download(key, probe)
            except FileNotFoundError:
                missing = True
            except Exception as error:
                response = getattr(error, 'response', None)
                if response is not None and response.status_code == 404:
                    missing = True
                else:
                    raise
            if not missing:
                if sha256_file(probe) != checksum:
                    raise ValueError('IMMUTABLE_REMOTE_OBJECT_COLLISION')
                return
            if self.root is not None:
                target = self.root / key
                target.parent.mkdir(parents=True, exist_ok=True)
                with tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as f:
                    temporary = Path(f.name)
                    with open(source, 'rb') as stream:
                        shutil.copyfileobj(stream, f)
                    f.flush()
                    os.fsync(f.fileno())
                try:
                    # Hard-link create is atomic and cannot replace an existing path.
                    os.link(temporary, target)
                except FileExistsError:
                    pass
                finally:
                    temporary.unlink(missing_ok=True)
            else:
                self.api.batch_bucket_files(self.bucket, add=[(source, key)])
            self.verified_download(key, probe, checksum)
