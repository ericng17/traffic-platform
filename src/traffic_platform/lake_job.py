import json

from psycopg.types.json import Jsonb

from .lake_retention import retire
from .lake_service import Lake
from .lake_checkpoint import backup


def run_job(store, settings, backend=None):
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
