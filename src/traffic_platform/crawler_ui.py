"""Read-only crawler monitor: durable captures are visible before upload succeeds."""

import hashlib
import hmac
import json
import os
import re
import sqlite3
import tempfile
import threading
import time
from collections import OrderedDict
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from fastapi import Depends, FastAPI, Header, HTTPException, Query
from fastapi.responses import FileResponse, Response

from .lake_storage import ObjectStore, safe_key

ASSETS = Path(__file__).with_name('crawler_web')
IMAGE_STATES = "('captured','uploaded','accepted','quarantined')"
MAX_IMAGE_BYTES = 5 * 1024**2


class Ledger:
    def __init__(self, directory):
        self.root = Path(directory).resolve()

    @contextmanager
    def read(self):
        conn = None
        try:
            conn = sqlite3.connect((self.root / 'ledger.sqlite3').as_uri() + '?mode=ro', uri=True, timeout=2)
            conn.row_factory = sqlite3.Row
            conn.execute('PRAGMA query_only=ON')
            conn.execute('BEGIN')
        except sqlite3.Error:
            if conn is not None:
                conn.close()
            raise HTTPException(503, 'Ledger chưa sẵn sàng; hãy khởi động crawler trước.') from None
        try:
            yield conn
        except sqlite3.Error:
            raise HTTPException(503, 'Ledger đang bận hoặc chưa sẵn sàng; hãy thử lại.') from None
        finally:
            conn.close()

    @staticmethod
    def config(conn):
        row = conn.execute('SELECT config,next_slot FROM settings WHERE id=1').fetchone()
        if row is None:
            raise HTTPException(503, 'Crawler chưa khởi tạo ledger.')
        return json.loads(row['config']), row['next_slot']

    @staticmethod
    def image(row):
        if row is None:
            return None
        result = dict(row)
        result['preview_url'] = '/api/images/' + result['image_id']
        return result

    def status(self, now):
        with self.read() as conn:
            config, next_slot = self.config(conn)
            states = [dict(row) for row in conn.execute(
                'SELECT state,count(*) AS images FROM slots WHERE slot>=? GROUP BY state', (now - 3600,))]
            pending = dict(conn.execute(
                'SELECT count(*) AS images,coalesce(sum(size),0) AS bytes,min(slot) AS oldest_slot '
                'FROM slots WHERE state IN ("writing","captured","uploaded","quarantined")').fetchone())
            cameras = []
            for node in config['node_ids']:
                last = conn.execute('SELECT * FROM slots WHERE camera_id=? ORDER BY slot DESC LIMIT 1',
                                    (node,)).fetchone()
                image = conn.execute(
                    f'SELECT * FROM slots WHERE camera_id=? AND state IN {IMAGE_STATES} '
                    'AND sha256 IS NOT NULL AND captured_at IS NOT NULL ORDER BY slot DESC LIMIT 1',
                    (node,)).fetchone()
                cameras.append({'camera_id': node, 'latest_attempt': dict(last) if last else None,
                                'latest_image': self.image(image)})
            pauses = [dict(row) for row in conn.execute('SELECT * FROM pauses WHERE until>?', (now,))]
        interval = config['capture_interval_seconds']
        age = max(0, now - (next_slot - interval)) if next_slot is not None else None
        return {'collector_id': config['collector_id'], 'bucket_uri': config['bucket_uri'],
                'camera_count': len(cameras), 'capture_interval_seconds': interval,
                'reported_at': datetime.fromtimestamp(now, timezone.utc).isoformat(),
                'window_seconds': 3600, 'states': states, 'pending': pending, 'pauses': pauses,
                'schedule_age_seconds': age, 'stale': age is None or age > max(60, interval * 3),
                'cameras': cameras}

    def history(self, camera_id, limit, before_slot):
        with self.read() as conn:
            config, _ = self.config(conn)
            if camera_id not in config['node_ids']:
                raise HTTPException(404, 'Camera không thuộc crawler này.')
            rows = conn.execute(
                f'SELECT * FROM slots WHERE camera_id=? AND state IN {IMAGE_STATES} '
                'AND sha256 IS NOT NULL AND captured_at IS NOT NULL AND (? IS NULL OR slot<?) '
                'ORDER BY slot DESC LIMIT ?', (camera_id, before_slot, before_slot, limit + 1)).fetchall()
        return {'items': [self.image(row) for row in rows[:limit]],
                'next_before_slot': rows[limit - 1]['slot'] if len(rows) > limit else None}

    def lookup(self, image_id):
        with self.read() as conn:
            config, _ = self.config(conn)
            row = conn.execute(f'SELECT * FROM slots WHERE image_id=? AND state IN {IMAGE_STATES} '
                               'AND sha256 IS NOT NULL AND captured_at IS NOT NULL', (image_id,)).fetchone()
        if row is None:
            raise HTTPException(404, 'Không có ảnh bền vững trong lịch sử ledger còn giữ.')
        return config, dict(row)


class Previews:
    def __init__(self, ledger, objects=None):
        self.ledger, self.objects = ledger, objects
        self.cache = OrderedDict()
        self.lock = threading.Lock()
        self.downloads = threading.BoundedSemaphore(2)

    def get(self, image_id):
        config, row = self.ledger.lookup(image_id)
        with self.lock:
            cached = self.cache.get(image_id)
            if cached is not None:
                self.cache.move_to_end(image_id)
                return cached
        path = self.ledger.root / 'images' / (image_id + '.jpg')
        body = None
        try:
            # Never follow a local symlink, even with a compromised spool directory.
            with open(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), 'rb', closefd=True) as stream:
                body = stream.read(MAX_IMAGE_BYTES + 1)
        except FileNotFoundError:
            pass
        except OSError:
            raise HTTPException(409, 'Không đọc được file ảnh local an toàn.') from None
        if body is None:
            if row['uploaded_at'] is None:
                raise HTTPException(404, 'Ảnh local không còn; chưa có bản upload được xác minh.')
            try:
                key = safe_key(row['object_key'])
            except (ValueError, TypeError):
                raise HTTPException(409, 'Object key không hợp lệ.') from None
            if not key.startswith(config['object_prefix'] + '/'):
                raise HTTPException(409, 'Object key không thuộc crawler.')
            if not self.downloads.acquire(blocking=False):
                raise HTTPException(429, 'Đang tải ảnh khác; hãy thử lại.', headers={'Retry-After': '2'})
            try:
                with tempfile.TemporaryDirectory(prefix='crawler-preview-') as directory:
                    objects = self.objects or ObjectStore(config['bucket_uri'])
                    target = objects.download(key, Path(directory) / 'image.jpg')
                    with open(target, 'rb') as stream:
                        body = stream.read(MAX_IMAGE_BYTES + 1)
            except Exception:
                raise HTTPException(502, 'Chưa đọc được ảnh từ Bucket; kiểm tra kết nối và quyền HF_TOKEN.') from None
            finally:
                self.downloads.release()
        if len(body) > MAX_IMAGE_BYTES or hashlib.sha256(body).hexdigest() != row['sha256']:
            raise HTTPException(409, 'Checksum ảnh không khớp ledger; không hiển thị ảnh.')
        if not body.startswith(b'\xff\xd8'):
            raise HTTPException(409, 'Ảnh không phải JPEG hợp lệ.')
        with self.lock:
            self.cache[image_id] = body
            self.cache.move_to_end(image_id)
            while len(self.cache) > 64 or sum(map(len, self.cache.values())) > 16 * 1024**2:
                self.cache.popitem(last=False)
        return body


def create_app(directory, token, objects=None, clock=time.time):
    if not token:
        raise ValueError('CRAWLER_API_TOKEN_REQUIRED_FOR_UI')
    ledger = Ledger(directory)
    previews = Previews(ledger, objects)
    app = FastAPI(title='Crawler monitor', docs_url=None, redoc_url=None, openapi_url=None)

    @app.middleware('http')
    async def security_headers(request, call_next):
        response = await call_next(request)
        response.headers['Cache-Control'] = 'no-store'
        if response.headers.get('content-type', '').startswith('image/jpeg'):
            response.headers['Cache-Control'] = 'private, max-age=60'
        response.headers['X-Content-Type-Options'] = 'nosniff'
        response.headers['Referrer-Policy'] = 'no-referrer'
        response.headers['Content-Security-Policy'] = (
            "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' blob:; "
            "connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'")
        return response

    def authenticated(authorization: str | None = Header(default=None)):
        if authorization is None or not hmac.compare_digest(authorization.encode(), ('Bearer ' + token).encode()):
            raise HTTPException(401, 'Mã truy cập không đúng.')

    @app.get('/')
    def index():
        return FileResponse(ASSETS / 'index.html', media_type='text/html')

    @app.get('/assets/{name}')
    def asset(name: str):
        if name not in ('app.js', 'style.css'):
            raise HTTPException(404)
        return FileResponse(ASSETS / name)

    @app.get('/api/status', dependencies=[Depends(authenticated)])
    def status():
        return ledger.status(clock())

    @app.get('/api/cameras/{camera_id}/images', dependencies=[Depends(authenticated)])
    def history(camera_id: str, limit: int = Query(default=12, ge=1, le=48),
                before_slot: int | None = Query(default=None, ge=0)):
        return ledger.history(camera_id, limit, before_slot)

    @app.get('/api/images/{image_id}', dependencies=[Depends(authenticated)])
    def image(image_id: str):
        if not re.fullmatch('[0-9a-f]{64}', image_id):
            raise HTTPException(404, 'Ảnh không tồn tại.')
        return Response(previews.get(image_id), media_type='image/jpeg')

    return app


def arguments(parser):
    parser.add_argument('--spool', default='data/crawler-28')
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=28001)


def command(args):
    import uvicorn
    app = create_app(args.spool, os.environ.get('CRAWLER_API_TOKEN'))
    uvicorn.run(app, host=args.host, port=args.port)
