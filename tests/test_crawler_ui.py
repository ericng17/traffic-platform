import io
import time
from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient
from PIL import Image

from traffic_platform.crawler_config import load_config
from traffic_platform.crawler_spool import Spool
from traffic_platform.crawler_ui import Ledger, create_app
from traffic_platform.lake_storage import ObjectStore


@pytest.fixture
def monitor(tmp_path):
    config, nodes = load_config('config/crawler-28.json')
    spool = Spool(tmp_path / 'spool', config, nodes)
    objects = ObjectStore('file://' + str(tmp_path / 'objects'))
    now = int(time.time()) // 13 * 13 + 1
    app = create_app(spool.root, 'test-access', objects=objects, clock=lambda: now)
    with TestClient(app) as client:
        yield spool, objects, client, now
    spool.close()


def capture(spool, now, seed=1):
    row = spool.plan(now)[0]
    image = io.BytesIO()
    Image.new('RGB', (128, 128), color=(seed, 50, 100)).save(image, format='JPEG')
    body = image.getvalue()
    spool.accept(row, body, datetime.fromtimestamp(now, timezone.utc))
    return row, body


AUTH = {'Authorization': 'Bearer test-access'}


def test_requires_token_and_serves_only_public_shell(monitor):
    spool, _, client, _ = monitor
    with pytest.raises(ValueError, match='TOKEN_REQUIRED'):
        create_app(spool.root, '')
    response = client.get('/')
    assert response.status_code == 200 and 'Nhìn thấy dữ liệu' in response.text
    assert 'test-access' not in response.text
    assert "frame-ancestors 'none'" in response.headers['Content-Security-Policy']
    for path in ('/api/status', '/api/cameras/test/images', '/api/images/' + 'a' * 64):
        assert client.get(path).status_code == 401
        assert client.get(path, headers={'Authorization': 'Bearer wrong'}).status_code == 401
    assert client.get('/assets/app.js').status_code == 200
    assert client.get('/assets/ledger.sqlite3').status_code == 404


def test_local_preview_before_upload_and_camera_attempts(monitor):
    spool, _, client, now = monitor
    row, body = capture(spool, now)
    # A newer failed attempt must not hide the last successfully captured image.
    next_row = spool.plan(now + 13)[0]
    spool.finish(next_row['image_id'], 'fetch_error', 'TimeoutError')
    response = client.get('/api/status', headers=AUTH)
    data = response.json()
    assert data['camera_count'] == 28
    assert data['pending']['images'] == 1
    assert data['pending']['bytes'] == len(body)
    camera = data['cameras'][0]
    assert camera['latest_attempt']['state'] == 'fetch_error'
    assert camera['latest_image']['image_id'] == row['image_id']
    assert camera['latest_image']['state'] == 'captured'
    assert data['cameras'][1]['latest_image'] is None
    preview = client.get(camera['latest_image']['preview_url'], headers=AUTH)
    assert preview.status_code == 200 and preview.content == body
    assert preview.headers['content-type'] == 'image/jpeg'
    assert preview.headers['cache-control'].startswith('private')
    assert spool.path(row['image_id']).read_bytes() == body
    assert spool.db.execute('SELECT state FROM slots WHERE image_id=?', (row['image_id'],)).fetchone()[0] == 'captured'


def test_accepted_preview_reads_bucket_after_spool_cleanup(monitor):
    spool, objects, client, now = monitor
    row, body = capture(spool, now)
    saved = spool.db.execute('SELECT * FROM slots WHERE image_id=?', (row['image_id'],)).fetchone()
    objects.put_verified(saved['object_key'], spool.path(row['image_id']), saved['sha256'])
    spool.uploaded(row['image_id'])
    spool.accepted(row['image_id'])
    assert not spool.path(row['image_id']).exists()
    response = client.get('/api/images/' + row['image_id'], headers=AUTH)
    assert response.status_code == 200 and response.content == body
    assert not spool.path(row['image_id']).exists()


@pytest.mark.parametrize('remote', [False, True])
def test_corrupt_images_are_never_displayed(monitor, remote):
    spool, objects, client, now = monitor
    row, _ = capture(spool, now)
    if remote:
        saved = spool.db.execute('SELECT * FROM slots WHERE image_id=?', (row['image_id'],)).fetchone()
        objects.put_verified(saved['object_key'], spool.path(row['image_id']), saved['sha256'])
        spool.uploaded(row['image_id'])
        spool.accepted(row['image_id'])
        path = objects.root / saved['object_key']
    else:
        path = spool.path(row['image_id'])
    path.write_bytes(b'wrong-image')
    assert client.get('/api/images/' + row['image_id'], headers=AUTH).status_code == 409


def test_history_paginates_without_repeats_and_rejects_unknown_camera(monitor):
    spool, _, client, now = monitor
    first, _ = capture(spool, now, 1)
    second, _ = capture(spool, now + 13, 60)
    camera = first['camera_id']
    response = client.get(f'/api/cameras/{camera}/images?limit=1', headers=AUTH)
    data = response.json()
    assert data['items'][0]['image_id'] == second['image_id']
    assert data['next_before_slot'] is not None
    next_page = client.get(f'/api/cameras/{camera}/images?limit=1&before_slot={data["next_before_slot"]}',
                           headers=AUTH).json()
    assert next_page['items'][0]['image_id'] == first['image_id']
    assert next_page['next_before_slot'] is None
    assert client.get('/api/cameras/unknown/images', headers=AUTH).status_code == 404
    assert client.get(f'/api/cameras/{camera}/images?limit=49', headers=AUTH).status_code == 422
    assert client.get('/api/images/not-an-id', headers=AUTH).status_code == 404


def test_missing_ledger_is_reported_without_creating_files(tmp_path):
    directory = tmp_path / 'missing'
    with TestClient(create_app(directory, 'test-access')) as client:
        assert client.get('/api/status', headers=AUTH).status_code == 503
    assert not directory.exists()


def test_stale_schedule_and_missing_local_file_are_explicit(monitor):
    spool, _, client, now = monitor
    row, _ = capture(spool, now)
    stale = Ledger(spool.root).status(now + 120)
    assert stale['stale'] is True
    spool.path(row['image_id']).unlink()
    response = client.get('/api/images/' + row['image_id'], headers=AUTH)
    assert response.status_code == 404


def test_preview_rejects_symlink(monitor, tmp_path):
    spool, _, client, now = monitor
    row, body = capture(spool, now)
    target = tmp_path / 'outside.jpg'
    target.write_bytes(body)
    spool.path(row['image_id']).unlink()
    spool.path(row['image_id']).symlink_to(target)
    assert client.get('/api/images/' + row['image_id'], headers=AUTH).status_code == 409
