from copy import deepcopy

from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
import pytest

from traffic_platform.api import create_app
from traffic_platform.forecast_dashboard import cohort, data
from traffic_platform.settings import Settings


def cameras():
    return cohort('config/cameras/cohort-28.json')


def insert_forecast(store, lane='live', fixture=False, nodes=None, deployment='model-a'):
    nodes = nodes or [row['camera_id'] for row in cameras()]
    result = {'model_kind': 'stgcn', 'model_id': deployment, 'detector_id': 'counting-policy',
              'graph_id': 'graph', 'origin': 1790000040, 'node_ids': nodes,
              'horizon_minutes': [1, 15, 30, 60], 'counts': [[[i + 1., 0., 2., 0.] for _ in nodes] for i in range(4)],
              'fixture': fixture, 'quality': {'degraded': True, 'missing_nodes': 1, 'max_gap_minutes': 2}}
    with store.connect() as conn:
        conn.execute('INSERT INTO forecasts(deployment_id,lane,origin,model_id,graph_id,detector_id,input_sha256,result) '
            'VALUES(%s,%s,%s,%s,%s,%s,%s,%s)', (deployment, lane, result['origin'], deployment,
                                               'graph', result['detector_id'], 'tensor', Jsonb(result)))
    return result


def test_dashboard_static_serves_without_data_access_or_inline_scripts():
    client = TestClient(create_app(Settings(api_token='test-token')))
    response = client.get('/dashboard')
    assert response.status_code == 200
    assert "script-src 'self'" in response.headers['content-security-policy']
    assert 'unsafe-inline' not in response.headers['content-security-policy']
    assert client.get('/dashboard/assets/app.js').status_code == 200
    assert client.get('/dashboard/data').status_code == 401
    assert client.get('/dashboard/assets/../api.py').status_code == 404


@pytest.mark.integration
def test_no_forecast_is_explicit_and_auth_applies(integration_store):
    store = integration_store
    client = TestClient(create_app(Settings(database_url=store.database_url, api_token='test-token'), store))
    assert client.get('/dashboard/data').status_code == 401
    response = client.get('/dashboard/data', headers={'Authorization': 'Bearer test-token'})
    assert response.status_code == 200
    payload = response.json()
    assert payload['state'] == 'waiting_for_forecast' and payload['forecast'] is None
    assert len(payload['cameras']) == 28 and payload['observations'] == []
    assert client.get('/dashboard/data?history_minutes=361', headers={'Authorization': 'Bearer test-token'}).status_code == 422


@pytest.mark.integration
def test_history_matches_detector_and_camera_without_filling_gaps(integration_store):
    store, nodes = integration_store, cameras()
    result = insert_forecast(store)
    original = deepcopy(result)
    for detector, camera, counts in [('counting-policy', nodes[0]['camera_id'], [0., 0., 0., 0.]),
                                     ('other-detector', nodes[0]['camera_id'], [999., 0., 0., 0.]),
                                     ('counting-policy', nodes[1]['camera_id'], [8., 0., 0., 0.])]:
        store.save_minutes('live', [dict(camera_id=camera, detector_id=detector, minute_end=result['origin'],
            revision=1, two_wheel=counts[0], bus=counts[1], car=counts[2], truck=counts[3],
            valid_images=1, error_images=0, span_seconds=0., eligible=False)])
    report = data(store, Settings(), nodes, history_minutes=3, now=result['origin'] + 240)
    assert report['state'] == 'stale'
    assert report['observations'][0]['counts'] is None
    assert report['observations'][-1]['counts'] == [0., 0., 0., 0.]
    assert report['history_quality'] == {'observed_minutes': 1, 'missing_minutes': 2, 'eligible_minutes': 0}
    assert report['forecast']['points'][-1]['timestamp'] == result['origin'] + 3600
    assert report['forecast']['quality']['degraded'] is True
    assert result == original
    with store.connect() as conn:
        assert conn.execute('SELECT result FROM forecasts').fetchone()['result'] == original
    assert data(store, Settings(), nodes, now=result['origin'] + 60)['state'] == 'available'


@pytest.mark.integration
def test_fixture_other_cohort_and_backfill_are_not_forecast_choices(integration_store):
    store = integration_store
    insert_forecast(store, fixture=True, deployment='fixture')
    insert_forecast(store, nodes=['other-camera'], deployment='other-cohort')
    insert_forecast(store, lane='backfill', deployment='other-lane')
    assert data(store, Settings(), cameras())['state'] == 'waiting_for_forecast'
    with pytest.raises(ValueError, match='DEPLOYMENT_NOT_FOUND'):
        data(store, Settings(), cameras(), deployment_id='other-cohort')
    with pytest.raises(ValueError, match='CAMERA'):
        data(store, Settings(), cameras(), camera_id='outside')


@pytest.mark.integration
def test_open_dashboard_moves_to_latest_bundle_of_selected_model_kind(integration_store):
    store = integration_store
    original = insert_forecast(store, deployment='old')
    newer = insert_forecast(store, deployment='new')
    newer['origin'] += 60
    newer['detector_id'] = 'new-compatible-detector'
    with store.connect() as conn:
        conn.execute('UPDATE forecasts SET origin=%s,detector_id=%s,result=%s WHERE deployment_id=%s',
                     (newer['origin'], newer['detector_id'], Jsonb(newer), 'new'))
    report = data(store, Settings(), cameras(), deployment_id='old', now=newer['origin'] + 60)
    assert report['forecast']['deployment_id'] == 'new'
    assert report['forecast']['detector_id'] == 'new-compatible-detector'
    assert len(report['models']) == 1 and report['state'] == 'available'
    with store.connect() as conn:
        assert conn.execute("SELECT result FROM forecasts WHERE deployment_id='old'").fetchone()['result'] == original
