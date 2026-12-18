"""13-second camera capture with a bounded durable spool and verified-upload ingress.

PostgreSQL holds JPEG bytes only until remote verification; ledger and outbox transitions
share transactions. A capture is accepted only when its bytes commit, not at HTTP receipt.
"""

import hashlib
import io
import json
import logging
import re
import signal
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen

from PIL import Image, ImageStat
from psycopg.types.json import Jsonb

from .contracts import ImageEvent, digest, utc
from .lake_storage import ObjectStore, safe_key

LOG = logging.getLogger(__name__)
SCHEMA = """
INSERT INTO platform_schema VALUES (4) ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS collector_runs (
  collector_id text PRIMARY KEY, config jsonb NOT NULL, next_slot bigint NOT NULL,
  started_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS collector_slots (
  collector_id text NOT NULL, camera_id text NOT NULL, scheduled_epoch bigint NOT NULL,
  lane text NOT NULL DEFAULT 'live', image_id text NOT NULL UNIQUE,
  state text NOT NULL CHECK(state IN ('planned','captured','uploaded','enqueued',
                                    'missed','fetch_error','backpressure','unchanged')),
  captured_at timestamptz, received_at timestamptz, image_sha256 text,
  object_key text, image_bytes bytea, object_ready_at timestamptz,
  outbox_event_id text, enqueued_at timestamptz, kafka_ack_at timestamptz,
  attempts integer NOT NULL DEFAULT 0, retry_at timestamptz NOT NULL DEFAULT now(),
  error text, PRIMARY KEY(collector_id,camera_id,scheduled_epoch),
  CHECK ((state='captured') = (image_bytes IS NOT NULL)),
  CHECK (kafka_ack_at IS NULL OR state='enqueued'),
  CHECK (state NOT IN ('uploaded','enqueued') OR object_ready_at IS NOT NULL)
);
CREATE INDEX IF NOT EXISTS collector_pending ON collector_slots(collector_id,retry_at,scheduled_epoch)
  WHERE state IN ('captured','uploaded');
CREATE INDEX IF NOT EXISTS collector_outbox ON collector_slots(lane,outbox_event_id)
  WHERE outbox_event_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS collector_capacity ON collector_slots(collector_id)
  WHERE state IN ('captured','uploaded','enqueued') AND kafka_ack_at IS NULL;
CREATE INDEX IF NOT EXISTS collector_last_image ON collector_slots(collector_id,camera_id,scheduled_epoch DESC)
  WHERE state IN ('captured','uploaded','enqueued');
CREATE INDEX IF NOT EXISTS collector_coverage ON collector_slots(collector_id,scheduled_epoch);
"""


def error_code(error):
    # Only our constant codes or numeric HTTP status are safe to put in the ledger.
    if isinstance(error, ValueError) and re.fullmatch(r'[A-Z][A-Z0-9_]{1,99}', str(error)):
        return str(error)
    from urllib.error import HTTPError
    if isinstance(error, HTTPError):
        return f'HTTP_{error.code}'
    return type(error).__name__


def load_config(path):
    config = json.loads(Path(path).read_text())
    cohort = json.loads(Path(config['cohort_manifest']).read_text())
    cohort_id = cohort.pop('cohort_id')
    if digest(cohort) != cohort_id or config['cohort_id'] != cohort_id:
        raise ValueError('COLLECTOR_COHORT_CHECKSUM_MISMATCH')
    nodes = cohort['node_ids']
    if len(nodes) != 28 or len(set(nodes)) != 28 or cohort['camera_count'] != 28:
        raise ValueError('COLLECTOR_REQUIRES_28_DISTINCT_CAMERAS')
    if config['capture_interval_seconds'] != 13 or config['aggregation_window_seconds'] != 60:
        raise ValueError('COLLECTOR_WORKLOAD_MUST_BE_13_SECONDS_60_SECOND_WINDOWS')
    if not re.fullmatch(r'[a-zA-Z0-9_-]{1,80}', config['collector_id']):
        raise ValueError('INVALID_COLLECTOR_ID')
    endpoint = urlsplit(config['endpoint'])
    if endpoint.scheme != 'https' or endpoint.username or endpoint.query or endpoint.fragment:
        raise ValueError('COLLECTOR_ENDPOINT_REQUIRES_PUBLIC_HTTPS')
    safe_key(config['object_prefix'])
    if not config['bucket_uri'].startswith('hf://buckets/'):
        raise ValueError('COLLECTOR_REQUIRES_HF_BUCKET')
    if not 1 <= config['workers'] <= 28 or not 0 < config['request_timeout_seconds'] < 13:
        raise ValueError('INVALID_COLLECTOR_CONCURRENCY_OR_TIMEOUT')
    if not 5000 <= config['max_image_bytes'] <= 5 * 1024**2:
        raise ValueError('INVALID_MAX_IMAGE_BYTES')
    if not config['max_image_bytes'] <= config['max_pending_bytes'] <= 128 * 1024**2:
        raise ValueError('INVALID_MAX_PENDING_BYTES')
    if not 28 <= config['max_pending_images'] <= 4096 or not 1 <= config['retry_seconds'] <= 3600:
        raise ValueError('INVALID_COLLECTOR_QUEUE_OR_RETRY_LIMIT')
    return config, nodes


def validate_jpeg(body, limit):
    # Official endpoint's PNG placeholder, verified 2026-12-18; never treat it as an observation.
    if len(body) < 5000 and hashlib.sha256(body).hexdigest() == (
            '1ef51d905a2e9d42678f4a37d5d54ecf9407dfd683ef39607782ddd64ab1aed5'):
        raise ValueError('SOURCE_IMAGE_UNAVAILABLE')
    if not 5000 <= len(body) <= limit or not body.startswith(b'\xff\xd8'):
        raise ValueError('INVALID_JPEG_SIZE_OR_HEADER')
    with Image.open(io.BytesIO(body)) as image:
        if (image.format != 'JPEG' or image.width < 160 or image.height < 90
                or image.width > 4096 or image.height > 4096 or image.width * image.height > 4_194_304):
            raise ValueError('INVALID_JPEG_DIMENSIONS')
        image.load()
        if max(ImageStat.Stat(image.convert('RGB').resize((64, 64))).stddev) < 2:
            raise ValueError('JPEG_PLACEHOLDER')


def fetch_camera(config, camera_id):
    """No auth headers are forwarded from the HF client to the public camera endpoint."""
    query = urlencode({'id': camera_id, 't': time.time_ns() // 1_000_000})
    request = Request(config['endpoint'] + '?' + query, headers={
        'User-Agent': 'Mozilla/5.0 (compatible; HCMCameraResearch/1.0)',
        'Referer': 'https://giaothong.hochiminhcity.gov.vn/Map.aspx',
    })
    deadline = time.monotonic() + config['request_timeout_seconds']
    with urlopen(request, timeout=config['request_timeout_seconds']) as response:
        if int(response.headers.get('Content-Length', '0')) > config['max_image_bytes']:
            raise ValueError('IMAGE_RESPONSE_TOO_LARGE')
        chunks, size = [], 0
        while True:
            if time.monotonic() > deadline:
                raise TimeoutError('IMAGE_RESPONSE_DEADLINE')
            chunk = response.read1(min(65536, config['max_image_bytes'] + 1 - size))
            if not chunk:
                break
            size += len(chunk)
            if size > config['max_image_bytes']:
                raise ValueError('IMAGE_RESPONSE_TOO_LARGE')
            chunks.append(chunk)
    body = b''.join(chunks)
    received_at = datetime.now(timezone.utc)
    validate_jpeg(body, config['max_image_bytes'])
    # The endpoint supplies no trustworthy exposure timestamp. Record receipt UTC,
    # never the planned slot (or the server's Last-Modified) as observation time.
    return body, received_at


def probe(config, nodes):
    """One read-only attempt per camera; neither upload nor publish nor database access."""
    started = datetime.now(timezone.utc).isoformat()

    def one(camera_id):
        try:
            body, captured_at = fetch_camera(config, camera_id)
            return {'camera_id': camera_id, 'status': 'valid_jpeg', 'received_at': captured_at.isoformat(),
                    'bytes': len(body), 'sha256': hashlib.sha256(body).hexdigest()}
        except Exception as error:
            return {'camera_id': camera_id, 'status': 'error', 'error': error_code(error)}

    with ThreadPoolExecutor(max_workers=config['workers']) as pool:
        rows = list(pool.map(one, nodes))
    return {'schema_version': 1, 'collector_id': config['collector_id'], 'cohort_id': config['cohort_id'],
            'started_at': started, 'finished_at': datetime.now(timezone.utc).isoformat(),
            'kind': 'read_only_single_source_probe', 'rows': rows,
            'valid_jpeg': sum(row['status'] == 'valid_jpeg' for row in rows), 'expected_cameras': len(nodes)}


class Collector:
    def __init__(self, store, settings, config, nodes, objects=None):
        if settings.lane != 'live':
            raise ValueError('COLLECTOR_IS_LIVE_ONLY_USE_PUBLISH_FOR_HISTORICAL_BACKFILL')
        self.store, self.settings, self.config, self.nodes = store, settings, config, nodes
        self.id = config['collector_id']
        self.objects = objects or ObjectStore(config['bucket_uri'])

    @contextmanager
    def lease(self):
        with self.store.connect() as conn:
            conn.autocommit = True
            locked = conn.execute('SELECT pg_try_advisory_lock(hashtextextended(%s,0)) AS ok',
                                  ('collector:' + self.id,)).fetchone()['ok']
            if not locked:
                raise RuntimeError('COLLECTOR_ALREADY_RUNNING')
            try:
                yield conn
            finally:
                conn.execute('SELECT pg_advisory_unlock(hashtextextended(%s,0))', ('collector:' + self.id,))

    def plan(self, now=None):
        """Persist one batch of due slots AND its cursor. Record downtime, never backdate images."""
        now = int(time.time() if now is None else now)
        interval = self.config['capture_interval_seconds']
        pinned = {**self.config, 'node_ids': self.nodes, 'lane': self.settings.lane,
                  'database_binding': 'same_database_as_outbox'}
        with self.store.connect() as conn:
            conn.execute('INSERT INTO collector_runs(collector_id,config,next_slot) VALUES(%s,%s,%s) '
                         'ON CONFLICT DO NOTHING', (self.id, Jsonb(pinned), now // interval * interval))
            run = conn.execute('SELECT * FROM collector_runs WHERE collector_id=%s FOR UPDATE',
                               (self.id,)).fetchone()
            if run['config'] != pinned:
                raise ValueError('COLLECTOR_CONFIG_CHANGED_USE_NEW_COLLECTOR_ID')
            end = min(now // interval * interval, run['next_slot'] + interval * 255)
            for epoch in range(run['next_slot'], end + 1, interval):
                state = 'planned' if epoch + interval > now else 'missed'
                with conn.cursor() as cursor:
                    cursor.executemany(
                        'INSERT INTO collector_slots(collector_id,camera_id,scheduled_epoch,image_id,state,error) '
                        'VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING',
                        [(self.id, node, epoch, digest([self.id, node, epoch]), state,
                          'CAPTURE_WINDOW_ELAPSED' if state == 'missed' else None) for node in self.nodes])
            conn.execute('UPDATE collector_runs SET next_slot=%s WHERE collector_id=%s',
                         (max(run['next_slot'], end + interval), self.id))
            conn.execute("UPDATE collector_slots SET state='missed',error='CAPTURE_WINDOW_ELAPSED' "
                         "WHERE collector_id=%s AND state='planned' AND scheduled_epoch+%s<=%s",
                         (self.id, interval, now))
            return run['next_slot'] <= end and end + interval <= now

    def pending_capture(self):
        with self.store.connect() as conn:
            return conn.execute("SELECT * FROM collector_slots WHERE collector_id=%s AND state='planned' "
                                "ORDER BY scheduled_epoch,camera_id LIMIT 28", (self.id,)).fetchall()

    def fail_capture(self, row, state, error):
        with self.store.connect() as conn:
            conn.execute("UPDATE collector_slots SET state=%s,error=%s WHERE image_id=%s AND state='planned'",
                         (state, error, row['image_id']))

    def accept(self, row, body, captured_at):
        validate_jpeg(body, self.config['max_image_bytes'])
        captured_at = utc(captured_at)
        checksum = hashlib.sha256(body).hexdigest()
        key = safe_key(f"{self.config['object_prefix']}/{self.id}/{row['camera_id']}/"
                       f"{captured_at:%Y/%m/%d}/{row['image_id']}-{checksum}.jpg")
        with self.store.connect() as conn:
            # Serialize capacity checks and state transitions, not network I/O.
            conn.execute('SELECT 1 FROM collector_runs WHERE collector_id=%s FOR UPDATE', (self.id,))
            slot = conn.execute('SELECT state FROM collector_slots WHERE image_id=%s FOR UPDATE',
                                (row['image_id'],)).fetchone()
            if slot['state'] != 'planned':
                return
            last = conn.execute('SELECT image_sha256 FROM collector_slots WHERE collector_id=%s '
                                "AND camera_id=%s AND state IN ('captured','uploaded','enqueued') "
                                'ORDER BY scheduled_epoch DESC LIMIT 1',
                                (self.id, row['camera_id'])).fetchone()
            size = conn.execute("SELECT coalesce(sum(octet_length(image_bytes)),0) AS bytes, count(*) AS n "
                                "FROM collector_slots WHERE collector_id=%s "
                                "AND state IN ('captured','uploaded','enqueued') AND kafka_ack_at IS NULL",
                                (self.id,)).fetchone()
            state, error = 'captured', None
            if last and last['image_sha256'] == checksum:
                state, error = 'unchanged', 'IDENTICAL_PREVIOUS_IMAGE'
            elif (size['bytes'] + len(body) > self.config['max_pending_bytes']
                  or size['n'] >= self.config['max_pending_images']):
                state, error = 'backpressure', 'DURABLE_SPOOL_LIMIT'
            conn.execute('UPDATE collector_slots SET state=%s,error=%s,captured_at=%s,received_at=%s,'
                         'image_sha256=%s,object_key=%s,image_bytes=%s WHERE image_id=%s',
                         (state, error, captured_at, captured_at, checksum, key,
                          body if state == 'captured' else None, row['image_id']))

    def capture(self, fetcher=fetch_camera, now=None):
        self.plan(now)
        rows = self.pending_capture()

        def fetch_slot(row):
            if now is None and time.time() >= row['scheduled_epoch'] + self.config['capture_interval_seconds']:
                return None
            return fetcher(self.config, row['camera_id'])

        with ThreadPoolExecutor(max_workers=self.config['workers']) as pool:
            futures = {pool.submit(fetch_slot, row): row for row in rows}
            for future in as_completed(futures):
                row = futures[future]
                try:
                    result = future.result()
                except Exception as error:
                    # Do not persist exception strings: HTTP errors can contain credentials/URLs.
                    self.fail_capture(row, 'fetch_error', error_code(error))
                else:
                    if result is None:
                        self.fail_capture(row, 'missed', 'CAPTURE_WINDOW_ELAPSED')
                    else:
                        self.accept(row, *result)
        return len(rows)

    def drain_once(self, after_upload=None, before_commit=None):
        """Retry one image. Hooks model death at the two external/durable boundaries."""
        with self.store.connect() as conn:
            row = conn.execute("SELECT * FROM collector_slots WHERE collector_id=%s "
                               "AND state IN ('captured','uploaded') AND retry_at<=now() "
                               "ORDER BY scheduled_epoch,camera_id LIMIT 1", (self.id,)).fetchone()
        if row is None:
            return False
        try:
            if row['state'] == 'captured':
                with tempfile.TemporaryDirectory(prefix='collector-upload-') as directory:
                    source = Path(directory) / 'image.jpg'
                    source.write_bytes(bytes(row['image_bytes']))
                    self.objects.put_verified(row['object_key'], source, row['image_sha256'])
                if after_upload:
                    after_upload()
                with self.store.connect() as conn:
                    conn.execute("UPDATE collector_slots SET state='uploaded',image_bytes=NULL,"
                                 "object_ready_at=now(),error=NULL WHERE image_id=%s AND state='captured'",
                                 (row['image_id'],))
            image = ImageEvent(image_id=row['image_id'], camera_id=row['camera_id'],
                               captured_at=row['captured_at'], image_sha256=row['image_sha256'],
                               image_uri=self.config['bucket_uri'].rstrip('/') + '/' + row['object_key'])
            with self.store.connect() as conn:
                current = conn.execute('SELECT state FROM collector_slots WHERE image_id=%s FOR UPDATE',
                                       (row['image_id'],)).fetchone()
                if current['state'] == 'uploaded':
                    self.store.enqueue_image(conn, self.settings, image)
                    conn.execute("UPDATE collector_slots SET state='enqueued',outbox_event_id=%s,"
                                 "enqueued_at=now(),error=NULL WHERE image_id=%s",
                                 ('image:' + image.image_id, image.image_id))
                    if before_commit:
                        before_commit()
        except Exception as error:
            with self.store.connect() as conn:
                conn.execute('UPDATE collector_slots SET attempts=attempts+1,error=%s,'
                             "retry_at=now()+(%s * interval '1 second') WHERE image_id=%s "
                             "AND state IN ('captured','uploaded')",
                             (error_code(error), self.config['retry_seconds'], row['image_id']))
            LOG.warning('collector retry image_id=%s error=%s', row['image_id'], error_code(error))
        return True

    def report(self, start, end):
        start, end = utc(start), utc(end)
        if start >= end:
            raise ValueError('REPORT_REQUIRES_START_BEFORE_END')
        with self.store.connect() as conn:
            rows = conn.execute("SELECT camera_id, state, error, count(*) AS slots, "
                                "count(captured_at) AS received, count(object_ready_at) AS uploaded,"
                                "count(outbox_event_id) AS enqueued, count(kafka_ack_at) AS published,"
                                "count(*) FILTER (WHERE error IS NOT NULL) AS errors,"
                                "coalesce(sum(octet_length(image_bytes)),0) AS pending_bytes "
                                "FROM collector_slots WHERE collector_id=%s AND scheduled_epoch>=%s "
                                "AND scheduled_epoch<%s GROUP BY camera_id,state,error ORDER BY camera_id,state,error",
                                (self.id, start.timestamp(), end.timestamp())).fetchall()
            run = conn.execute('SELECT next_slot FROM collector_runs WHERE collector_id=%s',
                               (self.id,)).fetchone()
        totals = {field: sum(row[field] for row in rows)
                  for field in ('slots', 'received', 'uploaded', 'enqueued', 'published', 'errors', 'pending_bytes')}
        totals['pending_upload'] = sum(row['slots'] for row in rows if row['state'] == 'captured')
        totals['pending_enqueue'] = sum(row['slots'] for row in rows if row['state'] == 'uploaded')
        totals['pending_kafka'] = totals['enqueued'] - totals['published']
        return {'collector_id': self.id, 'cohort_id': self.config['cohort_id'],
                'start': start.isoformat(), 'end': end.isoformat(), 'slot_time': 'UTC scheduled time [start,end)',
                'capture_interval_seconds': 13, 'next_slot': run['next_slot'] if run else None,
                'cameras': self.nodes, 'totals': totals, 'rows': rows}

    def run(self, once=False):
        stop = threading.Event()
        previous = {sig: signal.signal(sig, lambda *_: stop.set()) for sig in (signal.SIGTERM, signal.SIGINT)}
        try:
            with self.lease() as lease:
                if once:
                    self.capture()
                    for _ in range(28):
                        if not self.drain_once():
                            break
                    return

                def upload_loop():
                    try:
                        while not stop.is_set():
                            if not self.drain_once():
                                stop.wait(1)
                    except Exception:
                        LOG.error('Collector upload loop stopped; inspect ledger and database connectivity')
                        stop.set()

                uploader = threading.Thread(target=upload_loop, name='collector-upload')
                uploader.start()
                try:
                    while not stop.is_set():
                        lease.execute('SELECT 1')  # fail closed if the single-runner connection dies
                        self.capture()
                        stop.wait(0.25)
                finally:
                    stop.set()
                    uploader.join()
        finally:
            for sig, handler in previous.items():
                signal.signal(sig, handler)
