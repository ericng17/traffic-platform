"""Authenticated image previews from the committed historical or live image index."""

from collections import OrderedDict
from datetime import datetime, timedelta, timezone
import hashlib
import io
import threading
import time
from urllib.parse import urlencode

from fastapi import Depends, HTTPException, Query
from fastapi.responses import Response
from PIL import Image, UnidentifiedImageError
import pyarrow.parquet as pq

from .contracts import ImageEvent
from .sources import hf_filesystem, read_bytes

MAX_IMAGE_BYTES = 5 * 1024**2
MAX_COLUMN_BYTES = 48 * 1024**2
MAX_CACHE_BYTES = 16 * 1024**2


def historical_event(row):
    return ImageEvent(**{key: row[key] for key in (
        'image_id', 'camera_id', 'captured_at', 'image_uri', 'image_sha256', 'row_index', 'image_column'
    )})


def select_image(store, lane, camera_id, at=None):
    end = datetime.now(timezone.utc) if at is None else datetime.fromtimestamp(at, timezone.utc)
    start = datetime.min.replace(tzinfo=timezone.utc) if at is None else end - timedelta(seconds=60)
    candidates = []
    with store.connect() as conn:
        live = conn.execute(
            'SELECT payload FROM image_records WHERE lane=%s AND camera_id=%s '
            'AND captured_at>=%s AND captured_at<%s '
            "AND payload->>'image_sha256' IS NOT NULL ORDER BY captured_at DESC,image_id DESC LIMIT 1",
            (lane, camera_id, start, end),
        ).fetchone()
        if live:
            candidates.append((ImageEvent.model_validate(live['payload']), None))
        inventories = conn.execute(
            "SELECT inventory_id FROM lake_image_inventories WHERE lane=%s AND state='COMMITTED'",
            (lane,),
        ).fetchall()
        for inventory in inventories:
            row = conn.execute(
                'SELECT image_id,camera_id,captured_at,image_uri,image_sha256,row_index,image_column '
                'FROM lake_image_index WHERE inventory_id=%s AND camera_id=%s '
                "AND captured_at>=%s AND captured_at<%s AND status='ok' AND image_sha256 IS NOT NULL "
                'ORDER BY captured_at DESC,image_id DESC LIMIT 1',
                (inventory['inventory_id'], camera_id, start, end),
            ).fetchone()
            if row:
                candidates.append((historical_event(row), inventory['inventory_id']))
    return max(candidates, key=lambda item: (item[0].captured_at, item[0].image_id)) if candidates else None


def indexed_image(store, lane, camera_id, image_id, inventory_id=None):
    with store.connect() as conn:
        if inventory_id is None:
            row = conn.execute('SELECT payload FROM image_records WHERE lane=%s AND camera_id=%s AND image_id=%s',
                               (lane, camera_id, image_id)).fetchone()
            event = ImageEvent.model_validate(row['payload']) if row else None
        else:
            row = conn.execute(
                'SELECT i.image_id,i.camera_id,i.captured_at,i.image_uri,i.image_sha256,i.row_index,i.image_column '
                'FROM lake_image_index i JOIN lake_image_inventories v USING(inventory_id) '
                "WHERE v.lane=%s AND v.state='COMMITTED' AND i.status='ok' "
                'AND i.inventory_id=%s AND i.camera_id=%s AND i.image_id=%s',
                (lane, inventory_id, camera_id, image_id),
            ).fetchone()
            event = historical_event(row) if row else None
    if event is None or not event.image_sha256:
        raise HTTPException(404, 'PREVIEW_IMAGE_NOT_INDEXED')
    # Only indexed HF objects are served by this HTTP endpoint.
    if not event.image_uri.startswith('hf://'):
        raise HTTPException(422, 'PREVIEW_REQUIRES_HF_SOURCE')
    return event


def image_bytes(event):
    if event.row_index is None:
        payload = read_bytes(event.image_uri, max_bytes=MAX_IMAGE_BYTES)
    else:
        # Range reads avoid copying an entire historical Parquet shard onto the VPS.
        with hf_filesystem().open(event.image_uri, 'rb', block_size=1024**2, cache_type='readahead') as stream:
            parquet = pq.ParquetFile(stream)
            column = parquet.schema_arrow.get_field_index(event.image_column)
            if column < 0:
                raise ValueError('PREVIEW_COLUMN_MISSING')
            offset = event.row_index
            payload = None
            for group in range(parquet.num_row_groups):
                metadata = parquet.metadata.row_group(group)
                if offset >= metadata.num_rows:
                    offset -= metadata.num_rows
                    continue
                # Include nested image fields when the HF Image feature stores a struct.
                columns = [metadata.column(i) for i in range(metadata.num_columns)
                           if metadata.column(i).path_in_schema.split('.')[0] == event.image_column]
                if sum(part.total_uncompressed_size for part in columns) > MAX_COLUMN_BYTES:
                    raise ValueError('PREVIEW_ROW_GROUP_TOO_LARGE')
                payload = parquet.read_row_group(group, columns=[event.image_column], use_threads=False)[
                    event.image_column][offset].as_py()
                break
        if isinstance(payload, dict):
            payload = payload.get('bytes')
    if not isinstance(payload, bytes) or len(payload) > MAX_IMAGE_BYTES:
        raise ValueError('PREVIEW_IMAGE_BYTES_INVALID')
    if hashlib.sha256(payload).hexdigest() != event.image_sha256:
        raise ValueError('PREVIEW_IMAGE_CHECKSUM_MISMATCH')
    return payload


class PreviewCache:
    def __init__(self):
        self.items = OrderedDict()
        self.lock = threading.Lock()
        self.slots = threading.BoundedSemaphore(2)

    def get(self, event, size):
        key = (event.image_sha256, size)
        with self.lock:
            cached = self.items.get(key)
            if cached and time.monotonic() - cached[0] < 600:
                self.items.move_to_end(key)
                return cached[1]
        if not self.slots.acquire(timeout=1):
            raise HTTPException(503, 'PREVIEW_BUSY_RETRY', headers={'Retry-After': '2'})
        try:
            payload = image_bytes(event)
            try:
                with Image.open(io.BytesIO(payload)) as image:
                    if image.width > 4096 or image.height > 4096 or image.width * image.height > 4_194_304:
                        raise ValueError('PREVIEW_DIMENSIONS_TOO_LARGE')
                    image.thumbnail((640, 360) if size == 'thumbnail' else (1920, 1080))
                    image = image.convert('RGB')
                    output = io.BytesIO()
                    image.save(output, format='JPEG', quality=85)
                    result = output.getvalue()
            except (OSError, UnidentifiedImageError) as error:
                raise ValueError('PREVIEW_IMAGE_DECODE_ERROR') from error
            with self.lock:
                self.items[key] = (time.monotonic(), result)
                self.items.move_to_end(key)
                while len(self.items) > 128 or sum(len(item[1]) for item in self.items.values()) > MAX_CACHE_BYTES:
                    self.items.popitem(last=False)
            return result
        finally:
            self.slots.release()


def attach(app, store, settings, authenticated, cameras):
    cache = PreviewCache()

    def check_camera(camera_id):
        if camera_id not in {camera['camera_id'] for camera in cameras()}:
            raise HTTPException(422, 'PREVIEW_CAMERA_OUTSIDE_COHORT')

    @app.get('/dashboard/preview', dependencies=[Depends(authenticated)])
    def preview(camera_id: str, at: int | None = Query(default=None, ge=60, le=253402300799)):
        check_camera(camera_id)
        selected = select_image(store, settings.lane, camera_id, at)
        mode = 'observation' if at is not None else 'latest'
        if selected is None:
            return {'state': 'missing', 'camera_id': camera_id, 'mode': mode}
        event, inventory = selected
        params = {'camera_id': camera_id, 'image_id': event.image_id}
        if inventory:
            params['inventory_id'] = inventory
        url = '/dashboard/preview/image?' + urlencode(params)
        return {'state': 'available', 'mode': mode, 'camera_id': camera_id,
                'image_id': event.image_id, 'captured_at': event.captured_at.isoformat(),
                'thumbnail_url': url + '&size=thumbnail', 'full_url': url + '&size=full'}

    @app.get('/dashboard/preview/image', dependencies=[Depends(authenticated)])
    def preview_image(camera_id: str, image_id: str = Query(min_length=1, max_length=256),
                      inventory_id: str | None = Query(default=None, max_length=256),
                      size: str = Query(default='thumbnail', pattern='^(thumbnail|full)$')):
        check_camera(camera_id)
        event = indexed_image(store, settings.lane, camera_id, image_id, inventory_id)
        try:
            payload = cache.get(event, size)
        except HTTPException:
            raise
        except ValueError as error:
            raise HTTPException(502, 'PREVIEW_VERIFICATION_OR_DECODE_FAILED') from error
        except Exception as error:
            raise HTTPException(502, 'PREVIEW_SOURCE_UNAVAILABLE') from error
        return Response(payload, media_type='image/jpeg', headers={
            'Cache-Control': 'private, max-age=600', 'X-Content-Type-Options': 'nosniff',
            'Vary': 'Authorization',
            'ETag': '"' + hashlib.sha256(payload).hexdigest() + '"',
        })
