"""Retire only complete remotely committed buckets; never aggregate new data on a partial working set."""

import time
from pathlib import Path

from .contracts import canonical
from . import lake_receipts as receipts


def retire(store, settings, apply=False, max_minutes=100):
    if settings.lake_hot_hours < 1 or settings.lake_cache_hours < 1:
        raise ValueError('RETENTION_WINDOWS_MUST_BE_POSITIVE')
    report = {'apply': apply, 'eligible_minutes': 0, 'raw_rows': 0, 'outbox_rows': 0, 'cache_files': 0}
    with store.connect() as conn:
        conn.execute('SELECT pg_advisory_xact_lock(hashtext(%s))', ('lake-retention:' + settings.lane,))
        candidates = conn.execute("""SELECT c.camera_id,c.detector_id,c.minute_end
          FROM count_events c WHERE c.lane=%s GROUP BY c.camera_id,c.detector_id,c.minute_end
          HAVING max(c.created_at)<now()-(%s * interval '1 hour')
          ORDER BY c.minute_end LIMIT %s""", (settings.lane, settings.lake_hot_hours, max_minutes)).fetchall()
        for row in candidates:
            key = (settings.lane, row['camera_id'], row['detector_id'], row['minute_end'])
            conn.execute('SELECT pg_advisory_xact_lock(hashtext(%s))', ('minute:' + canonical(key),))
            features = conn.execute("SELECT * FROM minute_features WHERE lane=%s AND camera_id=%s "
                                    "AND detector_id=%s AND minute_end=%s",
                                    key).fetchone()
            if not features or conn.execute('SELECT 1 FROM dirty_minutes WHERE lane=%s AND camera_id=%s '
                                            'AND detector_id=%s AND minute_end=%s', key).fetchone():
                continue
            silver = receipts.get(conn, settings.lake_bucket_uri, 'minute_features', settings.lane, features)
            gold = receipts.get(conn, settings.lake_bucket_uri, 'minute_series_v1', settings.lane, features)
            if not silver or not gold:
                continue
            counts = conn.execute("SELECT c.event_id,c.image_id FROM count_events c "
                                  "WHERE c.lane=%s AND c.camera_id=%s AND c.detector_id=%s AND c.minute_end=%s "
                                  "AND c.created_at<now()-(%s*interval '1 hour') AND " +
                                  receipts.exists_sql('counts', 'c'),
                                  (*key, settings.lake_hot_hours, settings.lake_bucket_uri)).fetchall()
            total = conn.execute('SELECT count(*) AS n FROM count_events WHERE lane=%s AND camera_id=%s '
                                 'AND detector_id=%s AND minute_end=%s', key).fetchone()['n']
            if not counts or len(counts) != total or features['revision'] != total:
                continue
            report['eligible_minutes'] += 1
            report['raw_rows'] += total
            if not apply:
                continue
            conn.execute('INSERT INTO lake_sealed_minutes(lane,camera_id,detector_id,minute_end,observations,'
                         'feature_commit_id) VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING',
                         (*key, total, gold['commit_id']))
            event_ids = ['count:' + r['event_id'] for r in counts]
            # Count outbox payload is identical to the immutable raw event which is already committed remotely.
            count_deleted = conn.execute('DELETE FROM outbox WHERE lane=%s AND event_id=ANY(%s) '
                                         'AND sent_at IS NOT NULL RETURNING event_id',
                                         (settings.lane, event_ids)).fetchall()
            # An image delivery is removed only when its Bronze manifest is committed as well.
            image_ids = ['image:' + r['image_id'] for r in counts]
            images_deleted = conn.execute("DELETE FROM outbox o WHERE o.lane=%s "
                                          "AND o.event_id=ANY(%s) AND o.sent_at IS NOT NULL "
                                          "AND " + receipts.exists_sql('image_manifests', 'o') +
                                          " RETURNING o.event_id",
                                          (settings.lane, image_ids, settings.lake_bucket_uri)).fetchall()
            report['outbox_rows'] += len(count_deleted) + len(images_deleted)
            conn.execute('DELETE FROM count_events WHERE lane=%s AND camera_id=%s AND detector_id=%s '
                         'AND minute_end=%s', key)
            receipts.forget(conn, 'counts', settings.lane, counts)
            deleted_ids = {r['event_id'] for r in images_deleted}
            receipts.forget(conn, 'image_manifests', settings.lane,
                            [r for r in counts if 'image:' + r['image_id'] in deleted_ids])
        # Preserve latest forecast per deployment; only drop old results once both remote datasets exist.
        if apply:
            removed = conn.execute("""DELETE FROM forecasts f WHERE f.lane=%s
                AND f.issued_at<now()-(%s*interval '1 hour')
                AND f.origin<(SELECT max(origin) FROM forecasts n WHERE n.deployment_id=f.deployment_id)
                AND """ + receipts.exists_sql('forecasts', 'f') + ' AND ' +
                receipts.exists_sql('forecast_inputs', 'f') + ' RETURNING f.deployment_id,f.origin',
                (settings.lane, settings.lake_hot_hours, settings.lake_bucket_uri,
                 settings.lake_bucket_uri)).fetchall()
            report['forecast_rows'] = len(removed)
            for dataset in ('forecasts', 'forecast_inputs'):
                receipts.forget(conn, dataset, settings.lane, removed)
        pending = conn.execute("SELECT manifest FROM lake_commits WHERE state='PENDING'").fetchall()
        protected = {o['sha256'] for p in pending for o in p['manifest']['add']}
        objects = conn.execute("SELECT sha256,metadata FROM lake_objects WHERE verified_at IS NOT NULL").fetchall()
        for obj in objects:
            if obj['sha256'] in protected:
                continue
            path = Path(settings.lake_dir) / '_managed' / 'staging' / (
                obj['sha256'] + '.' + obj['metadata']['format'])
            if path.exists() and path.stat().st_mtime < time.time() - settings.lake_cache_hours * 3600:
                report['cache_files'] += 1
                if apply:
                    path.unlink()
        report['input_files'] = 0
        inputs = conn.execute("SELECT f.local_path FROM lake_local_inputs f JOIN lake_objects o USING(object_id) "
                              "WHERE o.verified_at IS NOT NULL AND f.registered_at<now()-(%s*interval '1 hour') "
                              "AND NOT EXISTS(SELECT 1 FROM forecasts p WHERE p.result->>'input_archive'=f.local_path)",
                              (settings.lake_cache_hours,)).fetchall()
        allowed = (Path(settings.lake_dir) / 'gold' / 'forecast_inputs').resolve()
        for record in inputs:
            path = Path(record['local_path']).resolve()
            if not path.is_relative_to(allowed):
                raise ValueError('LOCAL_INPUT_RETENTION_PATH_OUTSIDE_ARCHIVE')
            report['input_files'] += 1
            if apply:
                path.unlink(missing_ok=True)
                conn.execute('DELETE FROM lake_local_inputs WHERE local_path=%s', (str(path),))
    return report
