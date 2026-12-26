import json

from psycopg.types.json import Jsonb

from .lake_retention import retire
from .lake_service import Lake
from .lake_checkpoint import backup


def run_job(store, settings, backend=None):
    # systemd stops waiting after 12 minutes but the container keeps running; never overlap with it.
    with store.connect() as guard:
        guard.autocommit = True  # Hold only the session lock, not an open transaction.
        if not guard.execute('SELECT pg_try_advisory_lock(hashtext(%s)) AS held',
                             ('lake-job:' + settings.lane,)).fetchone()['held']:
            result = {'skipped': 'LAKE_JOB_ALREADY_RUNNING', 'lane': settings.lane}
            print(json.dumps(result), flush=True)
            return result
        return _run_job(store, settings, backend)


def _run_job(store, settings, backend=None):
    with store.connect() as conn:
        job_id = conn.execute("INSERT INTO lake_jobs(lane,state) VALUES(%s,'RUNNING') RETURNING job_id",
                              (settings.lane,)).fetchone()['job_id']
    try:
        lake = Lake(store, settings, backend)
        result = lake.cycle()
        result['catalog_backup'] = backup(lake)
        # 28 cameras produce 756 camera-minutes during a worst-case 12m job + 15m timer gap.
        result['retention'] = retire(store, settings, apply=bool(settings.lake_retention_apply),
                                     max_minutes=1000, backend=backend)
    except Exception as error:
        with store.connect() as conn:
            conn.execute("UPDATE lake_jobs SET state='FAILED',finished_at=now(),summary=%s WHERE job_id=%s",
                         (Jsonb({'error_type': type(error).__name__, 'pending_commits_will_retry': True}), job_id))
        raise
    with store.connect() as conn:
        conn.execute("UPDATE lake_jobs SET state='SUCCEEDED',finished_at=now(),summary=%s WHERE job_id=%s",
                     (Jsonb(result), job_id))
    result['job_id'] = job_id
    print(json.dumps(result), flush=True)
    return result
