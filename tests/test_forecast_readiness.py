import json

import numpy as np
import pytest

from traffic_platform import forecast_readiness
from traffic_platform.contracts import CLASSES, digest
from traffic_platform.sources import sha256_file


@pytest.fixture
def candidate(tmp_path, monkeypatch):
    nodes = [f'camera-{i}' for i in range(28)]
    cohort = {'node_ids': nodes, 'camera_count': 28, 'dataset_id': 'test-only-dataset'}
    cohort['cohort_id'] = digest(cohort)
    cohort_path = tmp_path / 'cohort.json'
    cohort_path.write_text(json.dumps(cohort))
    root = tmp_path / 'bundle'
    root.mkdir()
    np.savez(root / 'arrays.npz', adjacency=np.eye(28), mean=np.zeros(4), std=np.ones(4))
    (root / 'bootstrap.json').write_text(json.dumps({'clock': 120, 'window': np.zeros((2, 28, 4)).tolist()}))
    identity = {'class_order': CLASSES, 'precision': 'fp32', 'identity_schema_version': 2,
                'config': {'weights_sha256': 'a' * 64, 'roi_sha256': 'b' * 64}}
    manifest = {'fixture': False, 'kind': 'test-only', 'node_ids': nodes, 'class_order': CLASSES,
                'dataset_id': cohort['dataset_id'], 'files': {}, 'source_hashes': {},
                'graph_id': digest([nodes, np.eye(28).tolist()]), 'kwargs': {'history': 2},
                'bootstrap_clock': 120, 'detector_id': digest(identity)}
    runtime = {'identity': identity, 'detector_id': digest(identity), 'gpu_available': True,
               'device': 'cuda:0', 'backend': 'ultralytics-yolo', 'historical_detector_id_reused': False,
               'cohort_camera_ids': nodes}
    monkeypatch.setattr(forecast_readiness, 'detector_policy', lambda *_: (identity['config'], None, None, None))

    def save():
        manifest['files'] = {name: sha256_file(root / name) for name in ('arrays.npz', 'bootstrap.json')}
        manifest['model_id'] = digest({k: v for k, v in manifest.items() if k != 'model_id'})
        (root / 'bundle.json').write_text(json.dumps(manifest))

    save()
    return root, cohort_path, manifest, runtime, save


def test_artifacts_cannot_establish_live_inference_or_rebind_a_detector(candidate):
    root, cohort, _, runtime, _ = candidate
    def check(report=None):
        return forecast_readiness.verify(root, cohort, 'unused-test-policy', report)

    assert check()['runtime_detector_binding'] == 'WAITING_FOR_GPU_RUNTIME'
    assert check(runtime)['runtime_detector_binding'] == 'MATCHED'
    assert not check(runtime)['live_inference_verified']
    assert check({**runtime, 'detector_id': 'other'})['runtime_detector_binding'] == 'BLOCKED_DETECTOR_ID_MISMATCH'


def test_readiness_rejects_corruption_and_node_order_mismatch(candidate):
    root, cohort, manifest, _, save = candidate
    manifest['node_ids'] = list(reversed(manifest['node_ids']))
    save()
    with pytest.raises(ValueError, match='NODE_CLASS_ORDER'):
        forecast_readiness.verify(root, cohort, 'unused-test-policy')
    manifest['node_ids'].reverse()
    save()
    (root / 'arrays.npz').write_bytes(b'corrupt')
    with pytest.raises(ValueError, match='FILE_CHECKSUM_MISMATCH'):
        forecast_readiness.verify(root, cohort, 'unused-test-policy')


def test_readiness_rejects_a_verified_file_with_invalid_scaling(candidate):
    root, cohort, _, _, save = candidate
    np.savez(root / 'arrays.npz', adjacency=np.eye(28), mean=np.zeros(4), std=np.zeros(4))
    save()
    with pytest.raises(ValueError, match='GRAPH_OR_SCALER_INVALID'):
        forecast_readiness.verify(root, cohort, 'unused-test-policy')
