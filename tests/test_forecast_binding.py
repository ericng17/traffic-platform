import json
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

from traffic_platform.contracts import CLASSES, digest
from traffic_platform.detector_compatibility import compare
from traffic_platform.forecast_binding import bind_bundle, preprocessing_identity, verify_preprocessing
from traffic_platform.sources import sha256_file


def test_detector_sample_parity_blocks_count_drift_and_missing_cameras():
    nodes = ['a', 'b']
    rows = [dict(image_id=f'{node}-{i}', camera_id=node, captured_at='2026-12-19T16:00:00Z',
                 image_uri='file:///test.jpg', image_sha256='a' * 64, row_index=None, image_column=None,
                 counts=[1, 0, 2, 0], max_det_reached=False) for node in nodes for i in range(2)]
    samples = {'samples': rows, 'historical_detector_id': 'historical', 'inventory_id': 'inventory',
               'selection': 'deterministic test-only samples'}
    policy = {'historical_detector_id': 'historical', 'node_ids': nodes}
    cache = SimpleNamespace(image=lambda _: None)
    detector = SimpleNamespace(predict_images=lambda events, _: [([1, 0, 2, 0], False)] * len(events))
    assert compare(detector, cache, samples, policy)['passed']
    detector.predict_images = lambda events, _: [([1, 0, 3, 0], False)] * len(events)
    report = compare(detector, cache, samples, policy)
    assert not report['passed'] and report['max_absolute_delta'] == 1
    with pytest.raises(ValueError, match='FULL_COHORT'):
        compare(detector, cache, {**samples, 'samples': rows[:2]}, policy)


def test_frozen_preprocessing_checks_full_series_and_scaler(tmp_path):
    fixtures = Path(__file__).parent / 'fixtures'
    with np.load(fixtures / 'preprocessing.npz', allow_pickle=False) as archive:
        d = dict(archive)
    parameters = json.loads((fixtures / 'preprocessing.json').read_text())
    age = np.full(2, 10**6, dtype=np.int64)
    ages = []
    observed = np.isfinite(d['observed']).all(axis=2)
    for available in observed:
        age = age + 1
        age[available] = 0
        ages.append(age.copy())
    np.savez(tmp_path / 'dataset.npz', node_ids=np.asarray(['a', 'b']), targets=d['observed'],
             inputs=d['expected'], clock=d['clock'], mean=d['mean'], std=d['std'],
             observed_mask=observed, missing_age_minutes=np.asarray(ages))
    metadata = {'dataset_id': 'test-only', 'node_ids': ['a', 'b'],
                'files': {'dataset.npz': {'sha256': sha256_file(tmp_path / 'dataset.npz')}}}
    (tmp_path / 'metadata.json').write_text(json.dumps(metadata))
    bundle = SimpleNamespace(manifest={'dataset_id': 'test-only', 'node_ids': ['a', 'b']},
                             arrays={'mean': d['mean'], 'std': d['std']}, parameters=parameters)
    assert verify_preprocessing(bundle, tmp_path)['passed']
    bundle.arrays['std'] = d['std'] * 2
    with pytest.raises(ValueError, match='SCALER_MISMATCH'):
        verify_preprocessing(bundle, tmp_path)


def test_binding_is_a_new_immutable_bundle_and_gap_is_unobserved(tmp_path):
    pytest.importorskip('torch')
    from traffic_platform.bundles import Bundle
    from traffic_platform.fixtures import make_fixture
    make_fixture(tmp_path / 'source', nodes=2, clock=1790000040)
    source = tmp_path / 'source/bundle'
    # Explicit test-only miniature checkpoint; no production artifacts or GPU evidence are used.
    manifest = json.loads((source / 'bundle.json').read_text())
    manifest['fixture'] = False
    manifest['model_id'] = digest({k: v for k, v in manifest.items() if k != 'model_id'})
    (source / 'bundle.json').write_text(json.dumps(manifest))
    original = (source / 'bundle.json').read_bytes()
    bundle = Bundle(source)
    identity = {'class_order': CLASSES, 'precision': 'fp32', 'identity_schema_version': 2,
                'config': {'weights_sha256': 'a' * 64, 'roi_sha256': 'b' * 64}}
    runtime = {'identity': identity, 'detector_id': digest(identity), 'gpu_available': True,
               'device': 'cuda:0', 'backend': 'ultralytics-yolo', 'historical_detector_id_reused': False,
               'cohort_camera_ids': manifest['node_ids']}
    compatibility = {'passed': True, 'policy_verified': True, 'historical_detector_id': manifest['detector_id'],
                     'node_ids': manifest['node_ids'], 'images': 4, 'exact_images': 4,
                     'max_absolute_delta': 0, 'detector_id': runtime['detector_id']}
    preprocessing = {'passed': True, 'dataset_id': manifest['dataset_id'],
                     'preprocessing_identity': preprocessing_identity(bundle)}
    start = '2026-09-21T14:17:00Z'
    output = tmp_path / 'candidate'
    with pytest.raises(ValueError, match='GPU_COUNTING_PARITY'):
        bind_bundle(source, output, runtime, {**compatibility, 'passed': False}, preprocessing, start)
    assert not output.exists()
    candidate = bind_bundle(source, output, runtime, compatibility, preprocessing, start)
    loaded = Bundle(output)
    assert candidate['model_id'] != manifest['model_id']
    assert candidate['files']['model.pt'] == manifest['files']['model.pt']
    assert candidate['graph_id'] == manifest['graph_id']
    assert candidate['detector_id'] == runtime['detector_id']
    assert loaded.bootstrap['clock'] > bundle.bootstrap['clock']
    assert np.asarray(loaded.bootstrap['quality'])[-1, :, 0].sum() == 0
    assert (source / 'bundle.json').read_bytes() == original


def test_multiple_models_advance_independently_in_one_process(monkeypatch):
    from traffic_platform import forecast
    bundles = [SimpleNamespace(manifest={'model_id': k, 'kind': k}) for k in ('a', 'b')]
    monkeypatch.setattr(forecast, 'run_once', lambda store, settings, bundle:
                        {'state': 'forecast', 'deployment_id': bundle.manifest['model_id'], 'origin': 120})
    results = forecast.run_many(None, None, bundles, once=True)
    assert [r['deployment_id'] for r in results] == ['a', 'b']
    with pytest.raises(ValueError, match='DISTINCT_BUNDLES'):
        forecast.run_many(None, None, [bundles[0], bundles[0]], once=True)
