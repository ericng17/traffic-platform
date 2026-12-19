"""Read-only forecast view, scoped to the pinned 28-camera cohort and detector."""
from copy import deepcopy
from datetime import datetime, timezone
import json
from pathlib import Path
import time

from fastapi import Depends, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from .contracts import CLASSES, digest


def cohort(path):
    value = json.loads(Path(path).read_text())
    identity = value.pop('cohort_id')
    if digest(value) != identity or value['camera_count'] != 28 or len(set(value['node_ids'])) != 28:
        raise ValueError('DASHBOARD_REQUIRES_PINNED_28_CAMERA_COHORT')
    names = {row['camera_id']: row.get('display_name', row['camera_id']) for row in value.get('cameras', [])}
    return [{'camera_id': node, 'name': names.get(node, node)} for node in value['node_ids']]


def data(store, settings, cameras, camera_id=None, deployment_id=None, history_minutes=120, now=None):
    now = time.time() if now is None else now
    nodes = [camera['camera_id'] for camera in cameras]
    camera_id = camera_id or nodes[0]
    if camera_id not in nodes or not 1 <= history_minutes <= 360:
        raise ValueError('INVALID_DASHBOARD_CAMERA_OR_HISTORY')
    with store.connect() as conn:
        conn.execute('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY')
        candidates = conn.execute('SELECT DISTINCT ON (deployment_id) deployment_id,result,issued_at '
            'FROM forecasts WHERE lane=%s ORDER BY deployment_id,origin DESC,issued_at DESC', (settings.lane,)).fetchall()
        candidates = [row for row in candidates if row['result'].get('node_ids')
                      and set(row['result']['node_ids']) == set(nodes) and not row['result'].get('fixture', True)]
        candidates.sort(key=lambda row: (row['result']['origin'], row['issued_at']), reverse=True)
        # The dashboard selects a model family. A rolling bundle deployment must not
        # leave an already open browser pinned to an older run of the same family.
        requested = next((row for row in candidates if row['deployment_id'] == deployment_id), None)
        newest = {}
        for row in candidates:
            newest.setdefault(row['result']['model_kind'], row)
        candidates = list(newest.values())
        models = [{'deployment_id': row['deployment_id'], 'kind': row['result']['model_kind'],
                   'model_id': row['result']['model_id'], 'detector_id': row['result']['detector_id'],
                   'origin': row['result']['origin']} for row in candidates]
        chosen = newest.get(requested['result']['model_kind']) if requested else (
            candidates[0] if candidates else None)
        if deployment_id and requested is None:
            raise ValueError('DASHBOARD_DEPLOYMENT_NOT_FOUND_IN_28_COHORT')
        base = {'scope': '28-camera forecast; observed mean vehicle presence in ROI',
                'cameras': cameras, 'camera_id': camera_id, 'models': models, 'class_order': CLASSES,
                'reported_at': datetime.fromtimestamp(now, timezone.utc).isoformat(),
                'history_source': 'hot PostgreSQL minute_features; gaps are null',
                'metric': 'Mean số xe xuất hiện trong ROI', 'observations': [], 'forecast': None}
        if chosen is None:
            return {**base, 'state': 'waiting_for_forecast'}
        result = deepcopy(chosen['result'])
        origin = int(result['origin'])
        rows = conn.execute('SELECT minute_end,counts,eligible,valid_images,error_images,span_seconds,revision '
            'FROM minute_features WHERE lane=%s AND detector_id=%s AND camera_id=%s AND minute_end>%s '
            'AND minute_end<=%s ORDER BY minute_end', (settings.lane, result['detector_id'], camera_id,
                                                      origin - history_minutes * 60, origin)).fetchall()
    indexed = {row['minute_end']: row for row in rows}
    observations = []
    for tick in range(origin - (history_minutes - 1) * 60, origin + 1, 60):
        row = indexed.get(tick)
        observations.append({'minute_end': tick, 'counts': row['counts'] if row else None,
            'eligible': bool(row and row['eligible']), 'valid_images': row['valid_images'] if row else 0,
            'error_images': row['error_images'] if row else 0, 'span_seconds': row['span_seconds'] if row else 0.,
            'revision': row['revision'] if row else None, 'missing': row is None or row['counts'] is None})
    index = result['node_ids'].index(camera_id)
    age = max(0., now - origin)
    points = [{'timestamp': origin + int(lead) * 60, 'horizon_minutes': lead,
               'counts': result['counts'][i][index]} for i, lead in enumerate(result['horizon_minutes'])]
    forecast = {'deployment_id': chosen['deployment_id'], 'model_id': result['model_id'],
                'kind': result['model_kind'], 'detector_id': result['detector_id'], 'origin': origin,
                'issued_at': chosen['issued_at'].isoformat(), 'stale': age > 180,
                'data_age_seconds': age, 'quality': result['quality'], 'points': points}
    return {**base, 'state': 'stale' if forecast['stale'] else 'available',
            'observations': observations, 'forecast': forecast,
            'history_quality': {'observed_minutes': sum(not row['missing'] for row in observations),
                                'missing_minutes': sum(row['missing'] for row in observations),
                                'eligible_minutes': sum(row['eligible'] for row in observations)}}


def attach(app, store, settings, authenticated, cohort_path=None):
    web = Path(__file__).with_name('forecast_web')
    cohort_path = cohort_path or Path(__file__).resolve().parents[2] / 'config/cameras/cohort-28.json'
    from .forecast_preview import attach as attach_preview
    attach_preview(app, store, settings, authenticated, lambda: cohort(cohort_path))
    app.mount('/dashboard/assets', StaticFiles(directory=web), name='forecast-assets')

    @app.get('/dashboard', include_in_schema=False)
    def dashboard():
        return FileResponse(web / 'index.html', headers={
            'Cache-Control': 'no-store', 'X-Content-Type-Options': 'nosniff',
            'Content-Security-Policy': "default-src 'self'; script-src 'self'; style-src 'self'; "
                                     "connect-src 'self'; img-src 'self' data: blob:; frame-ancestors 'none'"})

    @app.get('/dashboard/data', dependencies=[Depends(authenticated)])
    def dashboard_data(camera_id: str | None = None, deployment_id: str | None = None,
                       history_minutes: int = Query(default=120, ge=1, le=360)):
        try:
            return data(store, settings, cohort(cohort_path), camera_id, deployment_id, history_minutes)
        except ValueError as error:
            raise HTTPException(422, str(error)) from None
