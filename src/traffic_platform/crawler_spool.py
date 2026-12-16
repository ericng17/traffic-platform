"""SQLite WAL ledger and fsynced JPEG spool. Acceptance starts after both commit."""

import fcntl
import hashlib
import json
import os
import resource
import shutil
import sqlite3
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from .contracts import ImageEvent, canonical, digest, utc
from .sources import sha256_file

SCHEMA = """
CREATE TABLE IF NOT EXISTS settings(id INTEGER PRIMARY KEY CHECK(id=1),config TEXT NOT NULL,next_slot INTEGER);
CREATE TABLE IF NOT EXISTS slots(
 image_id TEXT PRIMARY KEY,camera_id TEXT NOT NULL,slot INTEGER NOT NULL,state TEXT NOT NULL,
 captured_at TEXT,sha256 TEXT,object_key TEXT,size INTEGER NOT NULL DEFAULT 0,
 uploaded_at REAL,accepted_at REAL,attempts INTEGER NOT NULL DEFAULT 0,
 retry_at REAL NOT NULL DEFAULT 0,error TEXT,UNIQUE(camera_id,slot)
);
CREATE INDEX IF NOT EXISTS slots_pending ON slots(state,retry_at,slot);
CREATE INDEX IF NOT EXISTS slots_recent ON slots(slot DESC);
CREATE INDEX IF NOT EXISTS slots_camera_recent ON slots(camera_id,slot DESC);
CREATE TABLE IF NOT EXISTS camera_state(camera_id TEXT PRIMARY KEY,sha256 TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS gaps(start_slot INTEGER NOT NULL,end_slot INTEGER NOT NULL,reason TEXT NOT NULL,
 PRIMARY KEY(start_slot,end_slot,reason));
CREATE TABLE IF NOT EXISTS pauses(stage TEXT PRIMARY KEY,until REAL NOT NULL,error TEXT NOT NULL);
"""


def sync_dir(directory):
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class Spool:
    def __init__(self, directory, config, nodes):
        self.root = Path(directory).resolve()
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.files = self.root / 'images'
        self.files.mkdir(exist_ok=True, mode=0o700)
        sync_dir(self.files)
        sync_dir(self.root)
        sync_dir(self.root.parent)
        self.config, self.nodes = config, nodes
        self.lock = threading.RLock()
        self.db = sqlite3.connect(self.root / 'ledger.sqlite3', timeout=30, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.executescript(SCHEMA)
        os.chmod(self.root / 'ledger.sqlite3', 0o600)
        # Pin identity and destination; operational tuning can change on restart.
        bound = {k: config[k] for k in ('collector_id', 'cohort_id', 'bucket_uri', 'object_prefix',
                                       'capture_interval_seconds', 'endpoint')}
        bound['node_ids'] = nodes
        with self.db:
            self.db.execute('INSERT OR IGNORE INTO settings(id,config) VALUES(1,?)', (canonical(bound),))
            if self.db.execute('SELECT config FROM settings').fetchone()[0] != canonical(bound):
                raise ValueError('CRAWLER_SPOOL_CONFIG_CONFLICT')

    @contextmanager
    def lease(self):
        with open(self.root / 'runner.lock', 'a') as handle:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise ValueError('CRAWLER_ALREADY_RUNNING') from None
            try:
                yield
            finally:
                fcntl.flock(handle, fcntl.LOCK_UN)

    def close(self):
        self.db.close()

    def path(self, image_id):
        return self.files / (image_id + '.jpg')

    def plan(self, now=None):
        interval = self.config['capture_interval_seconds']
        current = int(time.time() if now is None else now) // interval * interval
        with self.lock, self.db:
            cursor = self.db.execute('SELECT next_slot FROM settings').fetchone()[0]
            if cursor is not None and current < cursor:
                return []
            if cursor is not None and current > cursor:
                self.db.execute('INSERT OR IGNORE INTO gaps VALUES(?,?,?)', (cursor, current, 'DOWNTIME'))
            rows = [(digest([self.config['collector_id'], node, current]), node, current, 'planned')
                    for node in self.nodes]
            self.db.executemany('INSERT INTO slots(image_id,camera_id,slot,state) VALUES(?,?,?,?)', rows)
            self.db.execute('UPDATE settings SET next_slot=?', (current + interval,))
            return [dict(self.db.execute('SELECT * FROM slots WHERE image_id=?', (r[0],)).fetchone()) for r in rows]

    def finish(self, image_id, state, error=None):
        with self.lock, self.db:
            self.db.execute('UPDATE slots SET state=?,error=? WHERE image_id=? AND state="planned"',
                            (state, error, image_id))

    def accept(self, row, body, received_at, after_file=None):
        received_at = utc(received_at)
        checksum = hashlib.sha256(body).hexdigest()
        key = (f"{self.config['object_prefix']}/{row['camera_id']}/{received_at:%Y/%m/%d}/"
               f"{row['image_id']}-{checksum}.jpg")
        with self.lock:
            previous = self.db.execute('SELECT sha256 FROM camera_state WHERE camera_id=?',
                                       (row['camera_id'],)).fetchone()
            if previous and previous[0] == checksum:
                self.finish(row['image_id'], 'unchanged')
                return False
            capacity = self.db.execute('SELECT count(*),coalesce(sum(size),0) FROM slots '
                                       'WHERE state IN ("writing","captured","uploaded","quarantined")').fetchone()
            if (capacity[0] >= self.config['max_pending_images']
                    or capacity[1] + len(body) > self.config['max_pending_bytes']
                    or shutil.disk_usage(self.root).free < self.config['min_free_bytes'] + len(body)):
                self.finish(row['image_id'], 'backpressure', 'DURABLE_SPOOL_LIMIT')
                return False
            with self.db:
                self.db.execute('UPDATE slots SET state="writing",captured_at=?,sha256=?,object_key=?,size=? '
                                'WHERE image_id=? AND state="planned"',
                                (received_at.isoformat(), checksum, key, len(body), row['image_id']))
            path = self.path(row['image_id'])
            temporary = path.with_suffix('.partial')
            with open(temporary, 'wb') as output:
                output.write(body)
                output.flush()
                os.fsync(output.fileno())
            os.replace(temporary, path)
            sync_dir(self.files)
            if after_file:
                after_file()
            with self.db:
                self.db.execute('UPDATE slots SET state="captured" WHERE image_id=?', (row['image_id'],))
                self.db.execute('INSERT INTO camera_state VALUES(?,?) ON CONFLICT(camera_id) '
                                'DO UPDATE SET sha256=excluded.sha256', (row['camera_id'], checksum))
        return True

    def recover(self):
        # Called exclusively under runner lease before any threads start.
        with self.lock, self.db:
            self.db.execute('UPDATE slots SET state="missed",error="PROCESS_INTERRUPTED" WHERE state="planned"')
            for row in self.db.execute('SELECT * FROM slots WHERE state="writing"').fetchall():
                final = self.path(row['image_id'])
                partial = final.with_suffix('.partial')
                source = final if final.exists() else partial
                if source.exists() and sha256_file(source) == row['sha256']:
                    if source != final:
                        os.replace(source, final)
                        sync_dir(self.files)
                    self.db.execute('UPDATE slots SET state="captured" WHERE image_id=?', (row['image_id'],))
                    self.db.execute('INSERT INTO camera_state VALUES(?,?) ON CONFLICT(camera_id) '
                                    'DO UPDATE SET sha256=excluded.sha256', (row['camera_id'], row['sha256']))
                else:
                    self.db.execute('UPDATE slots SET state="quarantined",error="INCOMPLETE_LOCAL_WRITE" '
                                    'WHERE image_id=?', (row['image_id'],))
        self.cleanup()

    def pending(self, state, excluded=(), now=None):
        with self.lock:
            now = time.time() if now is None else now
            pause = self.db.execute('SELECT until FROM pauses WHERE stage=?', (state,)).fetchone()
            if pause and pause[0] > now:
                return None
            rows = self.db.execute('SELECT * FROM slots WHERE state=? AND retry_at<=? ORDER BY slot,camera_id LIMIT ?',
                                   (state, now, len(excluded) + 1)).fetchall()
            return next((dict(r) for r in rows if r['image_id'] not in excluded), None)

    def uploaded(self, image_id):
        with self.lock, self.db:
            self.db.execute('UPDATE slots SET state="uploaded",uploaded_at=?,attempts=0,retry_at=0,error=NULL '
                            'WHERE image_id=? AND state="captured"', (time.time(), image_id))

    def pending_batch(self, excluded=(), now=None):
        with self.lock:
            now = time.time() if now is None else now
            pause = self.db.execute('SELECT until FROM pauses WHERE stage="captured"').fetchone()
            if pause and pause[0] > now:
                return []
            limit = self.config.get('upload_batch_images', 32)
            budget = self.config.get('upload_batch_bytes', 8 * 1024**2)
            candidates = self.db.execute('SELECT * FROM slots WHERE state="captured" AND retry_at<=? '
                                         'ORDER BY slot,camera_id LIMIT ?', (now, limit + len(excluded))).fetchall()
            rows, size = [], 0
            for row in candidates:
                if row['image_id'] in excluded:
                    continue
                if len(rows) >= limit or size + row['size'] > budget:
                    break
                rows.append(dict(row))
                size += row['size']
            return rows

    def accepted(self, image_id):
        with self.lock, self.db:
            self.db.execute('UPDATE slots SET state="accepted",accepted_at=?,error=NULL '
                            'WHERE image_id=? AND state="uploaded"', (time.time(), image_id))
        self.path(image_id).unlink(missing_ok=True)
        sync_dir(self.files)
        with self.lock, self.db:
            self.db.execute('UPDATE slots SET size=0 WHERE image_id=? AND state="accepted"', (image_id,))

    def failed(self, row, code, delay, permanent=False):
        with self.lock, self.db:
            until = time.time() + delay
            self.db.execute('UPDATE slots SET state=?,error=?,attempts=attempts+1,retry_at=? WHERE image_id=?',
                            ('quarantined' if permanent else row['state'], code, until, row['image_id']))
            if not permanent:
                # Back off the whole endpoint, not just one of thousands of pending images.
                self.db.execute('INSERT INTO pauses VALUES(?,?,?) ON CONFLICT(stage) DO UPDATE SET '
                                'until=max(pauses.until,excluded.until),error=excluded.error',
                                (row['state'], until, code))

    def event(self, row):
        return ImageEvent(image_id=row['image_id'], camera_id=row['camera_id'], captured_at=row['captured_at'],
                          image_sha256=row['sha256'], image_uri=self.config['bucket_uri'] + '/' + row['object_key'])

    def cleanup(self):
        cutoff = time.time() - self.config['history_days'] * 86400
        with self.lock, self.db:
            for row in self.db.execute('SELECT image_id FROM slots WHERE state="accepted" AND size>0').fetchall():
                self.path(row['image_id']).unlink(missing_ok=True)
            self.db.execute('UPDATE slots SET size=0 WHERE state="accepted" AND size>0')
            self.db.execute('DELETE FROM slots WHERE slot<? AND state IN '
                            '("accepted","missed","fetch_error","backpressure","unchanged")', (cutoff,))
            self.db.execute('DELETE FROM gaps WHERE end_slot<?', (cutoff,))
        sync_dir(self.files)

    def retry(self, image_id):
        with self.lock, self.db:
            row = self.db.execute('SELECT * FROM slots WHERE image_id=? AND state="quarantined"',
                                  (image_id,)).fetchone()
            if not row:
                raise ValueError('QUARANTINED_IMAGE_NOT_FOUND')
            if row['uploaded_at'] is None:
                path = self.path(image_id)
                if not path.exists() or sha256_file(path) != row['sha256']:
                    raise ValueError('LOCAL_IMAGE_REPAIR_REQUIRED')
            self.db.execute('UPDATE slots SET state=?,attempts=0,retry_at=0,error=NULL WHERE image_id=?',
                            ('uploaded' if row['uploaded_at'] is not None else 'captured', image_id))

    def report(self):
        with self.lock:
            rows = [dict(r) for r in self.db.execute('SELECT state,count(*) AS images,coalesce(sum(size),0) AS bytes '
                                                    'FROM slots GROUP BY state')]
            errors = [dict(r) for r in self.db.execute('SELECT camera_id,state,error,count(*) AS images FROM slots '
                                                      'WHERE error IS NOT NULL GROUP BY camera_id,state,error')]
            gaps = [dict(r) for r in self.db.execute('SELECT * FROM gaps ORDER BY start_slot')]
            pauses = [dict(r) for r in self.db.execute('SELECT * FROM pauses WHERE until>?', (time.time(),))]
            oldest = self.db.execute('SELECT min(slot) FROM slots WHERE state IN '
                                     '("captured","uploaded","quarantined")').fetchone()[0]
            next_slot = self.db.execute('SELECT next_slot FROM settings').fetchone()[0]
            cameras = [dict(r) for r in self.db.execute('SELECT camera_id,state,count(*) AS slots FROM slots '
                                                       'GROUP BY camera_id,state')]
            latency = dict(self.db.execute('SELECT avg(uploaded_at-slot) AS mean_slot_to_upload_seconds,'
                                           'max(uploaded_at-slot) AS max_slot_to_upload_seconds,'
                                           'avg(accepted_at-slot) AS mean_slot_to_ack_seconds,'
                                           'max(accepted_at-slot) AS max_slot_to_ack_seconds FROM slots').fetchone())
        return {'collector_id': self.config['collector_id'], 'bucket_uri': self.config['bucket_uri'],
                'camera_count': len(self.nodes), 'next_slot': next_slot, 'states': rows, 'cameras': cameras, 'errors': errors,
                'downtime': gaps, 'pauses': pauses,
                'oldest_pending_age_seconds': max(0, time.time() - oldest) if oldest else 0,
                'free_disk_bytes': shutil.disk_usage(self.root).free,
                'latency': latency, 'peak_rss_kib': resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                'process_cpu_seconds': time.process_time(),
                'reported_at': datetime.now(timezone.utc).isoformat()}

    def export(self, target):
        # Independent recovery manifest: includes only remotely verified images.
        with self.lock, open(target, 'w') as output:
            for row in self.db.execute('SELECT * FROM slots WHERE uploaded_at IS NOT NULL ORDER BY slot,camera_id'):
                output.write(json.dumps(self.event(row).model_dump(mode='json')) + '\n')
