"""Read pinned dataset shards and append-only bucket objects through one bounded cache."""

import hashlib
import io
import json
import os
import tempfile
import threading
import time
from contextlib import contextmanager
from functools import lru_cache
from pathlib import Path

import pyarrow.parquet as pq
from PIL import Image, UnidentifiedImageError

from .contracts import ImageEvent, digest, from_legacy


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


@lru_cache(maxsize=1)
def hf_filesystem():
    from huggingface_hub import HfFileSystem
    return HfFileSystem()


def read_bytes(uri, max_bytes=16 * 1024 * 1024):
    if uri.startswith("hf://"):
        hf_filesystem().invalidate_cache(uri)
        stream = hf_filesystem().open(uri, "rb", block_size=0)
    else:
        stream = open(uri.removeprefix("file://"), "rb")
    with stream:
        result = stream.read(max_bytes + 1)
    if len(result) > max_bytes:
        raise ValueError("SOURCE_EXCEEDS_SIZE_LIMIT")
    return result


class SourceCache:
    def __init__(self, directory, max_bytes=5_000_000_000):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.max_bytes = max_bytes
        self._lock = threading.RLock()
        self._pins = {}

    def prune(self, keep=()):
        with self._lock:
            objects = sorted(self.directory.glob('*.blob'), key=lambda path: path.stat().st_mtime)
            used = sum(path.stat().st_size for path in objects)
            for old in objects:
                if used <= self.max_bytes:
                    break
                if old not in keep and not self._pins.get(old):
                    used -= old.stat().st_size
                    old.unlink(missing_ok=True)

    @contextmanager
    def pinned(self, event):
        checksum = event.image_sha256 if event.row_index is None else None
        target = self.directory / (digest([event.image_uri, checksum]) + '.blob')
        with self._lock:
            self._pins[target] = self._pins.get(target, 0) + 1
        try:
            yield
        finally:
            with self._lock:
                self._pins[target] -= 1
                if not self._pins[target]:
                    del self._pins[target]
            self.prune()

    def get(self, uri, expected_sha256=None, max_object_bytes=None):
        limit = min(self.max_bytes, max_object_bytes or self.max_bytes)
        if not uri.startswith("hf://"):
            path = Path(uri.removeprefix("file://"))
            if max_object_bytes is not None and path.stat().st_size > limit:
                raise ValueError('IMAGE_BYTES_EXCEED_WORKER_BUDGET')
            if expected_sha256 and sha256_file(path) != expected_sha256:
                raise ValueError("SOURCE_CHECKSUM_MISMATCH")
            return path
        target = self.directory / (digest([uri, expected_sha256]) + ".blob")
        with self._lock:
            if target.exists() and expected_sha256 and sha256_file(target) != expected_sha256:
                target.unlink(missing_ok=True)  # Retry derived cache corruption from the source.
            if target.exists():
                if target.stat().st_size > limit:
                    raise ValueError('OBJECT_EXCEEDS_CACHE_BUDGET')
                target.touch()
                self.prune(keep=(target,))
                return target
        with tempfile.NamedTemporaryFile(dir=self.directory, delete=False, suffix=".partial") as output:
            temporary = Path(output.name)
            try:
                # Sequential downloads avoid directory-listing caches for newly uploaded objects.
                with hf_filesystem().open(uri, "rb", block_size=0) as source:
                    size = 0
                    for block in iter(lambda: source.read(1024 * 1024), b""):
                        size += len(block)
                        if size > limit:
                            raise ValueError("OBJECT_EXCEEDS_CACHE_BUDGET")
                        output.write(block)
                output.flush()
                os.fsync(output.fileno())
                if expected_sha256 and sha256_file(temporary) != expected_sha256:
                    raise ValueError("SOURCE_CHECKSUM_MISMATCH")
                with self._lock:
                    os.replace(temporary, target)
            except FileNotFoundError as error:
                # A published HF object that is temporarily unreadable must keep its Kafka offset pending.
                raise ConnectionError('HF_OBJECT_NOT_VISIBLE_RETRY') from error
            finally:
                temporary.unlink(missing_ok=True)
        self.prune(keep=(target,))
        return target

    def image(self, event: ImageEvent):
        with self.pinned(event):
            return self._image(event)

    def _image(self, event: ImageEvent):
        # Bucket paths in ready manifests are append-only; image hash is checked even for cached shards.
        path = self.get(event.image_uri, event.image_sha256 if event.row_index is None else None,
                        max_object_bytes=5 * 1024**2 if event.row_index is None else None)
        if event.row_index is None:
            payload = path.read_bytes()
        else:
            parquet = pq.ParquetFile(path)
            offset = event.row_index
            value = None
            for group in range(parquet.num_row_groups):
                size = parquet.metadata.row_group(group).num_rows
                if offset < size:
                    value = parquet.read_row_group(group, columns=[event.image_column])[
                        event.image_column
                    ][offset].as_py()
                    break
                offset -= size
            if isinstance(value, dict):
                value = value.get("bytes")
            if not isinstance(value, bytes):
                raise ValueError("MISSING_EMBEDDED_IMAGE_BYTES_OR_ROW")
            payload = value
        if event.image_sha256 and hashlib.sha256(payload).hexdigest() != event.image_sha256:
            raise ValueError("IMAGE_CHECKSUM_MISMATCH")
        try:
            with Image.open(io.BytesIO(payload)) as image:
                if image.width > 4096 or image.height > 4096 or image.width * image.height > 4_194_304:
                    raise ValueError('IMAGE_DIMENSIONS_EXCEED_WORKER_BUDGET')
                image.load()
                return image.convert("RGB")
        except (UnidentifiedImageError, OSError) as error:
            raise ValueError("IMAGE_DECODE_ERROR") from error


def manifest_rows(path):
    # Cache uses .blob names, so detect Parquet by its magic, not its extension.
    with open(path, "rb") as stream:
        parquet = stream.read(4) == b"PAR1"
    if parquet:
        for batch in pq.ParquetFile(path).iter_batches(batch_size=1024):
            yield from batch.to_pylist()
    else:
        with open(path) as stream:
            for line in stream:
                if line.strip():
                    yield json.loads(line)


def publish_manifest(store, settings, uri, checksum=None, cache_dir="data/cache", replay_id=None):
    cache = SourceCache(cache_dir)
    path = cache.get(uri, checksum)
    checksum = checksum or sha256_file(path)
    part_key = uri if replay_id is None else uri + "::replay::" + replay_id
    with store.connect() as conn:
        known = conn.execute("SELECT 1 FROM source_parts WHERE lane=%s AND uri=%s AND sha256=%s",
                             (settings.lane, part_key, checksum)).fetchone()
    if known:
        return 0
    n = 0
    # Each row commits independently. Interrupted parts replay safely from their start.
    for row in manifest_rows(path):
        image = from_legacy(row)
        store.publish_image(settings, image, replay_id)
        n += 1
    with store.connect() as conn:
        conn.execute("INSERT INTO source_parts(lane,uri,sha256,images) VALUES(%s,%s,%s,%s) "
                     "ON CONFLICT DO NOTHING", (settings.lane, part_key, checksum, n))
    return n


def watch_index(store, settings, uri, cache_dir="data/cache", once=False):
    while True:
        index = json.loads(read_bytes(uri))
        if index.get("schema_version") != 1 or not isinstance(index.get("parts"), list):
            raise ValueError("INVALID_READY_INDEX")
        for part in index["parts"]:
            if set(part) != {"uri", "sha256"}:
                raise ValueError("ready parts require exactly uri and sha256")
            n = publish_manifest(store, settings, part["uri"], part["sha256"], cache_dir)
            print(json.dumps({"stage": "source", "images": n}), flush=True)
        if once:
            return
        time.sleep(settings.poll_seconds)
