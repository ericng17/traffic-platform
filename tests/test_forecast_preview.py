import hashlib
import io
from datetime import datetime, timezone
from types import SimpleNamespace

from fastapi import HTTPException
from fastapi.testclient import TestClient
import pyarrow as pa
import pyarrow.parquet as pq
from PIL import Image
import pytest

from traffic_platform.api import create_app
from traffic_platform.contracts import ImageEvent
from traffic_platform import forecast_preview as preview
from traffic_platform.forecast_dashboard import cohort
from traffic_platform.settings import Settings


@pytest.fixture
def source(monkeypatch):
    output = io.BytesIO()
    Image.new('RGB', (1280, 720), '#296b59').save(output, 'JPEG')
    raw = output.getvalue()
    camera = cohort('config/cameras/cohort-28.json')[0]['camera_id']
    event = ImageEvent(image_id='preview-test', camera_id=camera,
                       captured_at=datetime(2026, 11, 30, 4, 50, 52, tzinfo=timezone.utc),
                       image_uri='hf://datasets/owner/repo@' + 'a' * 40 + '/image.jpg',
                       image_sha256=hashlib.sha256(raw).hexdigest())
    monkeypatch.setattr(preview, 'read_bytes', lambda *args, **kwargs: raw)
    return event, raw


def test_direct_image_requires_matching_sha256(source):
    event, raw = source
    assert preview.image_bytes(event) == raw
    with pytest.raises(ValueError, match='CHECKSUM_MISMATCH'):
        preview.image_bytes(event.model_copy(update={'image_sha256': 'b' * 64}))


@pytest.mark.parametrize('nested', [False, True])
def test_embedded_parquet_uses_locator_and_checksum(source, monkeypatch, nested):
    event, raw = source
    value = {'bytes': raw, 'path': None} if nested else raw
    output = io.BytesIO()
    pq.write_table(pa.table({'image': [value, value]}), output, row_group_size=1)
    filesystem = SimpleNamespace(open=lambda *args, **kwargs: io.BytesIO(output.getvalue()))
    monkeypatch.setattr(preview, 'hf_filesystem', lambda: filesystem)
    event = event.model_copy(update={'row_index': 1, 'image_column': 'image'})
    assert preview.image_bytes(event) == raw
    with pytest.raises(ValueError, match='BYTES_INVALID'):
        preview.image_bytes(event.model_copy(update={'row_index': 5}))
    monkeypatch.setattr(preview, 'MAX_COLUMN_BYTES', 1)
    with pytest.raises(ValueError, match='ROW_GROUP_TOO_LARGE'):
        preview.image_bytes(event)


def test_thumbnail_and_full_are_cached_separately(source, monkeypatch):
    event, _ = source
    cache = preview.PreviewCache()
    thumb = cache.get(event, 'thumbnail')
    assert Image.open(io.BytesIO(thumb)).size == (640, 360)
    monkeypatch.setattr(preview, 'image_bytes', lambda event: pytest.fail('cache downloaded twice'))
    assert cache.get(event, 'thumbnail') == thumb
    assert len(cache.items) == 1


def test_preview_cache_does_not_cache_invalid_images(source, monkeypatch):
    event, _ = source
    monkeypatch.setattr(preview, 'image_bytes', lambda event: b'invalid image')
    cache = preview.PreviewCache()
    with pytest.raises(ValueError, match='DECODE_ERROR'):
        cache.get(event, 'thumbnail')
    assert not cache.items
    assert cache.slots.acquire(blocking=False)
    cache.slots.release()


def test_preview_endpoints_auth_scope_metadata_and_bytes(source, monkeypatch):
    event, _ = source
    client = TestClient(create_app(Settings(api_token='test-token')))
    headers = {'Authorization': 'Bearer test-token'}
    requested = []

    def select(store, lane, camera_id, at):
        requested.append((lane, camera_id, at))
        return event, 'inventory-a'

    monkeypatch.setattr(preview, 'select_image', select)
    monkeypatch.setattr(preview, 'indexed_image', lambda *args, **kwargs: event)
    url = '/dashboard/preview?camera_id=' + event.camera_id
    assert client.get(url).status_code == 401
    assert client.get('/dashboard/preview/image?camera_id=x&image_id=y').status_code == 401
    assert client.get('/dashboard/preview?camera_id=outside', headers=headers).status_code == 422
    response = client.get(url + '&at=1796014260', headers=headers)
    assert response.status_code == 200
    metadata = response.json()
    assert metadata['mode'] == 'observation' and requested[-1][2] == 1796014260
    assert 'inventory_id=inventory-a' in metadata['thumbnail_url']
    assert 'image_uri' not in metadata and 'token' not in metadata['thumbnail_url']
    image = client.get(metadata['thumbnail_url'], headers=headers)
    assert image.status_code == 200 and image.headers['content-type'] == 'image/jpeg'
    assert Image.open(io.BytesIO(image.content)).size == (640, 360)
    assert image.headers['vary'] == 'Authorization'
    full = client.get(metadata['full_url'], headers=headers)
    assert Image.open(io.BytesIO(full.content)).size == (1280, 720)
    assert client.get(url, headers=headers).json()['mode'] == 'latest'
    assert client.get(metadata['full_url'].replace('size=full', 'size=invalid'), headers=headers).status_code == 422


def test_missing_preview_and_failed_readback_are_explicit(source, monkeypatch):
    event, _ = source
    client = TestClient(create_app(Settings(api_token='test-token')))
    headers = {'Authorization': 'Bearer test-token'}
    monkeypatch.setattr(preview, 'select_image', lambda *args: None)
    response = client.get('/dashboard/preview?camera_id=' + event.camera_id, headers=headers)
    assert response.status_code == 200 and response.json()['state'] == 'missing'
    monkeypatch.setattr(preview, 'indexed_image', lambda *args: event)
    monkeypatch.setattr(preview, 'read_bytes', lambda *args, **kwargs: b'corrupt')
    response = client.get('/dashboard/preview/image?camera_id=' + event.camera_id + '&image_id=preview-test',
                          headers=headers)
    assert response.status_code == 502
    assert response.json()['detail'] == 'PREVIEW_VERIFICATION_OR_DECODE_FAILED'


@pytest.mark.integration
def test_index_query_selects_only_the_requested_minute_and_lane(integration_store, source):
    from traffic_platform.live_image_index import record_image
    event, _ = source
    with integration_store.connect() as conn:
        record_image(conn, 'live', event)
        record_image(conn, 'backfill', event.model_copy(update={'image_id': 'other-lane'}))
        record_image(conn, 'live', event.model_copy(update={'image_id': 'next-minute',
                     'captured_at': datetime(2026, 11, 30, 4, 51, tzinfo=timezone.utc)}))
    end = int(datetime(2026, 11, 30, 4, 51, tzinfo=timezone.utc).timestamp())
    selected, inventory = preview.select_image(integration_store, 'live', event.camera_id, end)
    assert selected.image_id == event.image_id and inventory is None
    assert preview.select_image(integration_store, 'live', event.camera_id, end - 60) is None
    assert preview.indexed_image(integration_store, 'live', event.camera_id, event.image_id) == event
    with pytest.raises(HTTPException) as error:
        preview.indexed_image(integration_store, 'other-lane', event.camera_id, event.image_id)
    assert error.value.status_code == 404
