"""PostgreSQL is the durable inbox/outbox and serving store; Kafka is replayable transport."""

from contextlib import contextmanager
from datetime import datetime, timezone
import math
import time

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from .contracts import CountEvent, canonical, digest, minute_end

SCHEMA = """
CREATE TABLE IF NOT EXISTS platform_schema(version integer PRIMARY KEY);
INSERT INTO platform_schema VALUES (1) ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS source_parts (
  lane text NOT NULL, uri text NOT NULL, sha256 text NOT NULL, images bigint NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(lane,uri,sha256)
);
CREATE TABLE IF NOT EXISTS outbox (
  lane text NOT NULL, event_id text NOT NULL, topic text NOT NULL, key text NOT NULL,
  payload jsonb NOT NULL, sent_at timestamptz, created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY(lane,event_id)
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox(created_at) WHERE sent_at IS NULL;
CREATE TABLE IF NOT EXISTS count_events (
  lane text NOT NULL, event_id text NOT NULL, image_id text NOT NULL, camera_id text NOT NULL,
  detector_id text NOT NULL, captured_at timestamptz NOT NULL, minute_end bigint NOT NULL,
  status text NOT NULL CHECK(status IN ('ok','error')), counts double precision[], error text,
  payload jsonb NOT NULL, archived boolean NOT NULL DEFAULT false,
  created_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(lane,event_id),
  CHECK ((status='ok' AND array_length(counts,1)=4 AND error IS NULL)
      OR (status='error' AND counts IS NULL AND error IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS count_minutes ON count_events(lane,detector_id,minute_end,camera_id);
CREATE INDEX IF NOT EXISTS count_archive_pending ON count_events(lane,created_at) WHERE NOT archived;
CREATE TABLE IF NOT EXISTS dirty_minutes (
  lane text NOT NULL, camera_id text NOT NULL, detector_id text NOT NULL,
  minute_end bigint NOT NULL, revision bigint NOT NULL DEFAULT 1,
  PRIMARY KEY(lane,camera_id,detector_id,minute_end)
);
CREATE TABLE IF NOT EXISTS minute_features (
  lane text NOT NULL, camera_id text NOT NULL, detector_id text NOT NULL,
  minute_end bigint NOT NULL, revision bigint NOT NULL, counts double precision[],
  valid_images bigint NOT NULL, error_images bigint NOT NULL, span_seconds double precision NOT NULL,
  eligible boolean NOT NULL, archived boolean NOT NULL DEFAULT false,
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY(lane,camera_id,detector_id,minute_end)
);
CREATE INDEX IF NOT EXISTS feature_history ON minute_features(lane,detector_id,minute_end);
CREATE TABLE IF NOT EXISTS forecast_state (
  deployment_id text PRIMARY KEY, lane text NOT NULL, state jsonb NOT NULL,
  last_minute_end bigint NOT NULL, updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS forecasts (
  deployment_id text NOT NULL, lane text NOT NULL, origin bigint NOT NULL,
  model_id text NOT NULL, graph_id text NOT NULL, detector_id text NOT NULL,
  input_sha256 text NOT NULL, result jsonb NOT NULL, archived boolean NOT NULL DEFAULT false,
  issued_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(deployment_id,origin)
);
CREATE INDEX IF NOT EXISTS forecast_latest ON forecasts(lane,origin DESC);
CREATE TABLE IF NOT EXISTS dead_letters (
  lane text NOT NULL, message_id text NOT NULL, stage text NOT NULL,
  error text NOT NULL, payload jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY(lane,message_id,stage)
);
"""


class Store:
    def __init__(self, database_url):
        self.database_url = database_url

    @contextmanager
    def connect(self):
        with psycopg.connect(self.database_url, row_factory=dict_row) as conn:
            yield conn

    @staticmethod
    def _schemas():
        from .lake_catalog import SCHEMA as LAKE_SCHEMA
        from .collector import SCHEMA as COLLECTOR_SCHEMA
        from .image_index import SCHEMA as IMAGE_INDEX_SCHEMA
        from .historical_lake import SCHEMA as HISTORY_SCHEMA
        from .live_image_index import SCHEMA as LIVE_IMAGE_SCHEMA
        return SCHEMA, LAKE_SCHEMA, COLLECTOR_SCHEMA, IMAGE_INDEX_SCHEMA, HISTORY_SCHEMA, LIVE_IMAGE_SCHEMA

    def schema_current(self):
        """Read-only check; takes no lock on the hot tables."""
        with self.connect() as conn:
            if not conn.execute("SELECT to_regclass('platform_schema_applied') AS name").fetchone()['name']:
                return False
            return bool(conn.execute('SELECT 1 FROM platform_schema_applied WHERE sha256=%s',
                                     (digest(self._schemas()),)).fetchone())

    def ensure_schema(self):
        """For recurring jobs: ALTER TABLE against live writers stalls ingest even when nothing changes."""
        if not self.schema_current():
            self.migrate()

    def migrate(self, attempts=10, pause=1.0):
        # Give up before PostgreSQL's 1s deadlock_timeout: a queued ACCESS EXCLUSIVE lock blocks every
        # writer behind it, so release it and retry instead of waiting for a long transaction to finish.
        for attempt in range(attempts):
            try:
                with self.connect() as conn:
                    conn.execute("SET LOCAL lock_timeout='800ms'")
                    conn.execute("SELECT pg_advisory_xact_lock(911202601)")
                    for schema in self._schemas():
                        conn.execute(schema)
                    conn.execute('CREATE TABLE IF NOT EXISTS platform_schema_applied('
                                 'sha256 text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())')
                    conn.execute('INSERT INTO platform_schema_applied(sha256) VALUES(%s) ON CONFLICT DO NOTHING',
                                 (digest(self._schemas()),))
                return
            except (psycopg.errors.LockNotAvailable, psycopg.errors.DeadlockDetected) as error:
                if attempt == attempts - 1:
                    raise RuntimeError('SCHEMA_MIGRATION_LOCK_BUSY: a long transaction holds the platform tables; '
                                       'retry later') from error
                time.sleep(pause)

    @staticmethod
    def enqueue(conn, lane, event_id, topic, key, payload):
        inserted = conn.execute(
            "INSERT INTO outbox(lane,event_id,topic,key,payload) VALUES(%s,%s,%s,%s,%s) "
            "ON CONFLICT DO NOTHING RETURNING event_id",
            (lane, event_id, topic, key, Jsonb(payload)),
        ).fetchone()
        if not inserted:
            old = conn.execute(
                "SELECT topic,key,payload FROM outbox WHERE lane=%s AND event_id=%s", (lane, event_id)
            ).fetchone()
            if old != {"topic": topic, "key": key, "payload": payload}:
                raise ValueError("EVENT_ID_COLLISION: existing durable event has different content")
        return bool(inserted)

    @staticmethod
    def enqueue_many(conn, lane, events):
        """Pipeline a batch of immutable events, then verify conflicts in one query."""
        if not events:
            return
        expected = {}
        for event_id, topic, key, payload in events:
            value = {'topic': topic, 'key': key, 'payload': payload}
            if event_id in expected and canonical(expected[event_id]) != canonical(value):
                raise ValueError('EVENT_ID_COLLISION: conflicting events in batch')
            expected[event_id] = value
        with conn.cursor() as cursor:
            cursor.executemany(
                'INSERT INTO outbox(lane,event_id,topic,key,payload) VALUES(%s,%s,%s,%s,%s) '
                'ON CONFLICT DO NOTHING',
                [(lane, event_id, event['topic'], event['key'], Jsonb(event['payload']))
                 for event_id, event in expected.items()],
            )
        rows = conn.execute('SELECT event_id,topic,key,payload FROM outbox WHERE lane=%s AND event_id=ANY(%s)',
                            (lane, list(expected))).fetchall()
        actual = {row['event_id']: {key: row[key] for key in ('topic', 'key', 'payload')} for row in rows}
        if canonical(actual) != canonical(expected):
            raise ValueError('EVENT_ID_COLLISION: existing durable event has different content')

    def publish_image(self, settings, image, replay_id=None):
        with self.connect() as conn:
            return self.enqueue_image(conn, settings, image, replay_id)

    def enqueue_image(self, conn, settings, image, replay_id=None):
        """Allow ingress adapters to commit their progress with the outbox atomically."""
        from .live_image_index import record_image
        registered = record_image(conn, settings.lane, image)
        if not registered and replay_id is None:
            return False
        payload = image.model_dump(mode="json")
        key = "image:" + (digest([replay_id, image.image_id]) if replay_id else image.image_id)
        if replay_id is None and conn.execute(
            "SELECT 1 FROM lake_sealed_minutes WHERE lane=%s AND camera_id=%s AND minute_end=%s LIMIT 1",
            (settings.lane, image.camera_id, minute_end(image.captured_at)),
        ).fetchone():
            raise ValueError("IMAGE_MINUTE_RETIRED_USE_EXPLICIT_REPLAY_OR_COLD_REBUILD")
        return self.enqueue(conn, settings.lane, key,
                            settings.topic("images"), image.camera_id, payload)

    @staticmethod
    def insert_count(conn, lane, event):
        from .live_image_index import record_count
        payload = event.model_dump(mode="json")
        bucket = (lane, event.camera_id, event.detector_id, minute_end(event.captured_at))
        conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", ("minute:" + canonical(bucket),))
        if conn.execute("SELECT 1 FROM lake_sealed_minutes WHERE lane=%s AND camera_id=%s "
                        "AND detector_id=%s AND minute_end=%s", bucket).fetchone():
            Store.dead_letter(conn, lane, "RETIRED_MINUTE", payload,
                              "Raw working set retired; rebuild this minute from the committed lake snapshot")
            return False
        if not record_count(conn, lane, event):
            return False
        inserted = conn.execute(
            "INSERT INTO count_events(lane,event_id,image_id,camera_id,detector_id,captured_at,"
            "minute_end,status,counts,error,payload) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) "
            "ON CONFLICT DO NOTHING RETURNING event_id",
            (lane, event.event_id, event.image_id, event.camera_id, event.detector_id,
             event.captured_at, minute_end(event.captured_at), event.status,
             list(event.counts) if event.counts is not None else None, event.error, Jsonb(payload)),
        ).fetchone()
        if not inserted:
            previous = conn.execute(
                "SELECT payload FROM count_events WHERE lane=%s AND event_id=%s", (lane, event.event_id)
            ).fetchone()["payload"]
            if canonical(previous) != canonical(payload):
                raise ValueError("COUNT_ID_COLLISION: nondeterministic result or changed source")
            return False
        # Revision is total input cardinality, not a counter that resets after dirty rows are cleared.
        conn.execute(
            "INSERT INTO dirty_minutes(lane,camera_id,detector_id,minute_end,revision) "
            "VALUES(%s,%s,%s,%s,1) ON CONFLICT(lane,camera_id,detector_id,minute_end) "
            "DO UPDATE SET revision=dirty_minutes.revision+1",
            (lane, event.camera_id, event.detector_id, minute_end(event.captured_at)),
        )
        return True

    @staticmethod
    def dead_letter(conn, lane, stage, payload, error):
        def safe(value):
            if isinstance(value, float) and not math.isfinite(value):
                return str(value)
            if isinstance(value, dict):
                return {str(k): safe(v) for k, v in value.items()}
            if isinstance(value, (list, tuple)):
                return [safe(v) for v in value]
            return value

        payload = safe(payload)
        conn.execute(
            "INSERT INTO dead_letters(lane,message_id,stage,error,payload) VALUES(%s,%s,%s,%s,%s) "
            "ON CONFLICT DO NOTHING",
            (lane, digest(payload), stage, str(error)[:500], Jsonb(payload)),
        )

    def ingest_counts(self, lane, payloads):
        with self.connect() as conn:
            for payload in payloads:
                try:
                    event = CountEvent.model_validate(payload)
                except (ValueError, TypeError) as error:
                    self.dead_letter(conn, lane, "counts", payload, error)
                    continue
                self.insert_count(conn, lane, event)

    def dirty_query(self, lane):
        # lane is validated before interpolation; JDBC cannot bind parameters in dbtable.
        if lane not in ("live", "backfill"):
            raise ValueError("invalid lane")
        return f"""(SELECT c.camera_id,c.detector_id,c.minute_end,c.status,
          EXTRACT(EPOCH FROM c.captured_at)::double precision AS captured_epoch,
          c.counts[1] AS two_wheel,c.counts[2] AS bus,c.counts[3] AS car,c.counts[4] AS truck,
          count(*) OVER(PARTITION BY c.camera_id,c.detector_id,c.minute_end) AS revision
          FROM count_events c JOIN
          (SELECT camera_id,detector_id,minute_end FROM dirty_minutes
           WHERE lane='{lane}' ORDER BY minute_end,camera_id LIMIT 4096) d
          USING(camera_id,detector_id,minute_end) WHERE c.lane='{lane}') AS dirty_source"""

    def save_minutes(self, lane, records):
        with self.connect() as conn:
            for row in records:
                key = (lane, row["camera_id"], row["detector_id"], int(row["minute_end"]))
                values = [float(row[k]) if row.get(k) is not None else None
                          for k in ("two_wheel", "bus", "car", "truck")]
                counts = values if int(row["valid_images"]) else None
                conn.execute(
                    "INSERT INTO minute_features(lane,camera_id,detector_id,minute_end,revision,counts,"
                    "valid_images,error_images,span_seconds,eligible) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) "
                    "ON CONFLICT(lane,camera_id,detector_id,minute_end) DO UPDATE SET "
                    "revision=excluded.revision,counts=excluded.counts,valid_images=excluded.valid_images,"
                    "error_images=excluded.error_images,span_seconds=excluded.span_seconds,"
                    "eligible=excluded.eligible,archived=false,lake_commit_id=NULL,updated_at=now() "
                    "WHERE excluded.revision>minute_features.revision",
                    (*key, int(row["revision"]), counts, int(row["valid_images"]),
                     int(row["error_images"]), float(row["span_seconds"]), bool(row["eligible"])),
                )
                # Recheck actual input cardinality; concurrent inserts must leave the key dirty.
                conn.execute(
                    "DELETE FROM dirty_minutes d WHERE lane=%s AND camera_id=%s AND detector_id=%s "
                    "AND minute_end=%s AND (SELECT count(*) FROM count_events c WHERE c.lane=d.lane "
                    "AND c.camera_id=d.camera_id AND c.detector_id=d.detector_id "
                    "AND c.minute_end=d.minute_end)=%s", (*key, int(row["revision"])),
                )

    def latest_features(self, lane, detector_id, node_ids, start, stop):
        with self.connect() as conn:
            return conn.execute(
                "SELECT camera_id,minute_end,counts,eligible,revision,updated_at "
                "FROM minute_features WHERE lane=%s AND detector_id=%s AND camera_id=ANY(%s) "
                "AND minute_end>%s AND minute_end<=%s ORDER BY minute_end,camera_id",
                (lane, detector_id, node_ids, start, stop),
            ).fetchall()

    def status(self, lane):
        with self.connect() as conn:
            row = conn.execute(
                "SELECT (SELECT count(*) FROM outbox WHERE lane=%s AND sent_at IS NULL) pending_events,"
                "(SELECT count(*) FROM dirty_minutes WHERE lane=%s) pending_minutes,"
                "(SELECT max(minute_end) FROM minute_features WHERE lane=%s) latest_minute_end,"
                "(SELECT max(origin) FROM forecasts WHERE lane=%s) latest_forecast_origin,"
                "(SELECT count(*) FROM dead_letters WHERE lane=%s) dead_letters", (lane,) * 5,
            ).fetchone()
        row["server_time"] = datetime.now(timezone.utc).isoformat()
        return row


class WorkerStore(Store):
    """One reusable connection for the worker's sequential read and write transactions."""

    def __init__(self, database_url):
        super().__init__(database_url)
        self._connection = None

    @contextmanager
    def connect(self):
        if self._connection is None or self._connection.closed:
            self._connection = psycopg.connect(self.database_url, row_factory=dict_row, autocommit=True)
        try:
            with self._connection.transaction():
                yield self._connection
        except BaseException:
            if self._connection.broken:
                self.close()
            raise

    def close(self):
        if self._connection is not None:
            self._connection.close()
            self._connection = None
