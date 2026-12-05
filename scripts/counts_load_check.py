import json
import time
from datetime import datetime, timezone

from traffic_platform.contracts import CountEvent, digest
from traffic_platform.settings import Settings
from traffic_platform.store import Store

settings = Settings.env()
assert settings.lane == 'backfill'
store = Store(settings.database_url)
started = time.time()
detector = 'load-fixture-' + str(int(started))
nodes, ticks, interval = 144, 12, 10
for tick in range(ticks):
    scheduled = started + tick * interval
    time.sleep(max(0, scheduled - time.time()))
    captured = datetime.now(timezone.utc)
    with store.connect() as conn:
        for node in range(nodes):
            image_id = digest([detector, tick, node])
            event = CountEvent(event_id=digest([image_id, detector]), image_id=image_id,
                               camera_id=f'load-camera-{node:03d}', detector_id=detector,
                               captured_at=captured, status='ok', counts=[2, 0, 1, 0])
            store.enqueue(conn, settings.lane, 'count:' + event.event_id,
                          settings.topic('counts'), event.camera_id, event.model_dump(mode='json'))
    print(json.dumps({'stage': 'emit', 'tick': tick + 1, 'counts': (tick + 1) * nodes}), flush=True)
expected = nodes * ticks
deadline = time.monotonic() + 90
while True:
    with store.connect() as conn:
        row = conn.execute('SELECT count(*) AS n FROM count_events WHERE lane=%s AND detector_id=%s',
                           (settings.lane, detector)).fetchone()
        dirty = conn.execute('SELECT count(*) AS n FROM dirty_minutes WHERE lane=%s AND detector_id=%s',
                             (settings.lane, detector)).fetchone()['n']
    if row['n'] == expected and not dirty:
        break
    if time.monotonic() > deadline:
        raise RuntimeError('load test did not drain before deadline')
    time.sleep(3)
with store.connect() as conn:
    timing = conn.execute('SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM '
                          '(created_at-captured_at))) AS p50, percentile_cont(0.95) WITHIN GROUP '
                          '(ORDER BY EXTRACT(EPOCH FROM (created_at-captured_at))) AS p95, '
                          'max(EXTRACT(EPOCH FROM (created_at-captured_at))) AS maximum '
                          'FROM count_events WHERE lane=%s AND detector_id=%s',
                          (settings.lane, detector)).fetchone()
    features = conn.execute('SELECT count(*) AS n, sum(valid_images) AS observations '
                            'FROM minute_features WHERE lane=%s AND detector_id=%s',
                            (settings.lane, detector)).fetchone()
    dead = conn.execute('SELECT count(*) AS n FROM dead_letters WHERE lane=%s',
                        (settings.lane,)).fetchone()['n']
assert features['observations'] == expected and dead == 0
print(json.dumps({'passed': True, 'fixture': True, 'stage': 'counts_to_spark', 'nodes': nodes,
                  'interval_seconds': interval, 'nominal_counts_per_second': nodes / interval,
                  'counts': expected, 'minute_rows': features['n'], 'dead_letters': dead,
                  'pending_minutes': dirty, 'elapsed_seconds': round(time.time() - started, 2),
                  'capture_to_raw_inbox_seconds': {k: float(v) for k, v in timing.items()}}), flush=True)
