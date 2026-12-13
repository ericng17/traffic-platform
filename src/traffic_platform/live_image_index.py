"""Durable incremental image index, independent of hot outbox/count retention."""

from psycopg.types.json import Jsonb

from .contracts import canonical, utc

SCHEMA = """
CREATE TABLE IF NOT EXISTS image_records (
 lane text NOT NULL, image_id text NOT NULL, camera_id text NOT NULL,
 captured_at timestamptz NOT NULL, payload jsonb NOT NULL,
 bronze_commit_id text, created_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(lane,image_id)
);
CREATE INDEX IF NOT EXISTS image_records_camera_time
 ON image_records(lane,camera_id,captured_at,image_id);
CREATE TABLE IF NOT EXISTS image_count_records (
 lane text NOT NULL,event_id text NOT NULL,image_id text NOT NULL,camera_id text NOT NULL,
 captured_at timestamptz NOT NULL,payload jsonb NOT NULL,silver_commit_id text,
 PRIMARY KEY(lane,event_id)
);
CREATE INDEX IF NOT EXISTS image_count_records_image ON image_count_records(lane,image_id);
INSERT INTO platform_schema VALUES(5) ON CONFLICT DO NOTHING;
"""


def record_image(conn, lane, image):
    # Serialize registration and image/count identity validation for the same source.
    conn.execute('SELECT pg_advisory_xact_lock(hashtext(%s))', ('image:' + lane + ':' + image.image_id,))
    payload = image.model_dump(mode='json')
    previous = conn.execute('SELECT payload FROM image_records WHERE lane=%s AND image_id=%s',
                            (lane, image.image_id)).fetchone()
    if previous:
        if canonical(previous['payload']) != canonical(payload):
            raise ValueError('IMAGE_ID_COLLISION')
        return False
    if conn.execute('SELECT 1 FROM image_count_records WHERE lane=%s AND image_id=%s '
                    'AND (camera_id<>%s OR captured_at<>%s) LIMIT 1',
                    (lane, image.image_id, image.camera_id, image.captured_at)).fetchone():
        raise ValueError('IMAGE_COUNT_IDENTITY_MISMATCH')
    conn.execute('INSERT INTO image_records(lane,image_id,camera_id,captured_at,payload) VALUES(%s,%s,%s,%s,%s)',
                 (lane, image.image_id, image.camera_id, image.captured_at, Jsonb(payload)))
    return True


def record_count(conn, lane, event):
    conn.execute('SELECT pg_advisory_xact_lock(hashtext(%s))', ('image:' + lane + ':' + event.image_id,))
    image = conn.execute('SELECT camera_id,captured_at FROM image_records WHERE lane=%s AND image_id=%s',
                         (lane, event.image_id)).fetchone()
    if image and (image['camera_id'] != event.camera_id or image['captured_at'] != event.captured_at):
        raise ValueError('IMAGE_COUNT_IDENTITY_MISMATCH')
    payload = event.model_dump(mode='json')
    previous = conn.execute('SELECT payload FROM image_count_records WHERE lane=%s AND event_id=%s',
                            (lane, event.event_id)).fetchone()
    if previous:
        if canonical(previous['payload']) != canonical(payload):
            raise ValueError('COUNT_ID_COLLISION')
        return False
    conn.execute('INSERT INTO image_count_records(lane,event_id,image_id,camera_id,captured_at,payload) '
                 'VALUES(%s,%s,%s,%s,%s,%s)',
                 (lane, event.event_id, event.image_id, event.camera_id, event.captured_at, Jsonb(payload)))
    return True


def query(store, lane, camera_id, start, stop, limit=100, after=None):
    start, stop = utc(start), utc(stop)
    if start >= stop or (stop - start).total_seconds() > 31 * 86400 or not 1 <= limit <= 1000:
        raise ValueError('INVALID_IMAGE_QUERY_RANGE_OR_LIMIT')
    cursor = (utc(after[0]), after[1]) if after else (start, '')
    with store.connect() as conn:
        rows = conn.execute('SELECT * FROM image_records WHERE lane=%s AND camera_id=%s '
                            'AND captured_at>=%s AND captured_at<%s AND (captured_at,image_id)>(%s,%s) '
                            'ORDER BY captured_at,image_id LIMIT %s',
                            (lane, camera_id, start, stop, *cursor, limit + 1)).fetchall()
        more, rows = len(rows) > limit, rows[:limit]
        counts = conn.execute('SELECT image_id,payload,silver_commit_id FROM image_count_records '
                              'WHERE lane=%s AND image_id=ANY(%s) ORDER BY event_id',
                              (lane, [r['image_id'] for r in rows])).fetchall() if rows else []
    by_image = {}
    for count in counts:
        by_image.setdefault(count['image_id'], []).append(
            {**count['payload'], 'silver_commit_id': count['silver_commit_id']})
    return {'items': [{**r['payload'], 'bronze_commit_id': r['bronze_commit_id'],
                       'counts': by_image.get(r['image_id'], [])} for r in rows],
            'next': {'after_time': rows[-1]['captured_at'].isoformat(), 'after_image_id': rows[-1]['image_id']}
            if more else None}
