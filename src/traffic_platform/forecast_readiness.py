"""CPU-only bundle checks; never rebind a forecast bundle to an unverified detector."""
import argparse
import json
from pathlib import Path

import numpy as np

from .backup_bundle import save_json
from .contracts import CLASSES, digest
from .sources import sha256_file
from .worker import detector_policy
from .live_counts import gpu_evidence


def verify(bundle, cohort_path, detector_config, runtime_report=None):
    root = Path(bundle).resolve()
    manifest = json.loads((root / 'bundle.json').read_text())
    cohort = json.loads(Path(cohort_path).read_text())
    identity = cohort.pop('cohort_id')
    if digest(cohort) != identity:
        raise ValueError('FORECAST_COHORT_CHECKSUM_MISMATCH')
    if digest({k: v for k, v in manifest.items() if k != 'model_id'}) != manifest['model_id']:
        raise ValueError('FORECAST_BUNDLE_ID_MISMATCH')
    if manifest['fixture'] or manifest['node_ids'] != cohort['node_ids'] or manifest['class_order'] != CLASSES:
        raise ValueError('FORECAST_REQUIRES_REAL_BUNDLE_AND_EXACT_NODE_CLASS_ORDER')
    if manifest['dataset_id'] != cohort['dataset_id']:
        raise ValueError('FORECAST_DATASET_MISMATCH')
    for name, checksum in manifest['files'].items():
        path = root / name
        if Path(name).name != name or not path.resolve().is_relative_to(root) or sha256_file(path) != checksum:
            raise ValueError('FORECAST_BUNDLE_FILE_CHECKSUM_MISMATCH')
    model_root = Path(__file__).with_name('models')
    for name, checksum in manifest['source_hashes'].items():
        path = model_root / name
        if not path.resolve().is_relative_to(model_root.resolve()) or sha256_file(path) != checksum:
            raise ValueError('FORECAST_MODEL_SOURCE_CHECKSUM_MISMATCH')
    with np.load(root / 'arrays.npz', allow_pickle=False) as arrays:
        adjacency, mean, std = arrays['adjacency'], arrays['mean'], arrays['std']
        if (adjacency.shape != (28, 28) or not np.isfinite(adjacency).all()
                or digest([manifest['node_ids'], adjacency.tolist()]) != manifest['graph_id']
                or mean.shape != std.shape or mean.shape[-1] != 4
                or not np.isfinite(mean).all() or not np.isfinite(std).all() or (std <= 0).any()):
            raise ValueError('FORECAST_GRAPH_OR_SCALER_INVALID')
    bootstrap = json.loads((root / 'bootstrap.json').read_text())
    if (np.asarray(bootstrap['window']).shape != (manifest['kwargs']['history'], 28, 4)
            or bootstrap['clock'] != manifest['bootstrap_clock']):
        raise ValueError('FORECAST_BOOTSTRAP_MISMATCH')
    config, _, _, _ = detector_policy(detector_config, cohort_path)
    matched = gpu_evidence(runtime_report, manifest['detector_id'], manifest['node_ids'])
    return {'model_id': manifest['model_id'], 'kind': manifest['kind'], 'detector_id': manifest['detector_id'],
            'camera_count': 28, 'class_order': CLASSES, 'artifacts_ready': True,
            'node_order_verified': True, 'scaler_graph_bootstrap_verified': True,
            'weights_sha256': config['weights_sha256'], 'roi_sha256': config['roi_sha256'],
            'runtime_detector_binding': 'MATCHED' if matched else 'WAITING_FOR_GPU_RUNTIME' if runtime_report is None
                                        else 'BLOCKED_DETECTOR_ID_MISMATCH',
            'live_inference_verified': False,
            'note': 'Artifact verification does not establish counting-policy parity or a live forecast.'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bundle', required=True)
    parser.add_argument('--cohort', default='config/cameras/cohort-28.json')
    parser.add_argument('--detector-config', default='config/detector-28.json')
    parser.add_argument('--runtime-report')
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    runtime = json.loads(Path(args.runtime_report).read_text()) if args.runtime_report else None
    report = verify(args.bundle, args.cohort, args.detector_config, runtime)
    Path(args.output).parent.mkdir(parents=True, exist_ok=True)
    save_json(args.output, report)
    print(json.dumps(report))
    if report['runtime_detector_binding'] == 'BLOCKED_DETECTOR_ID_MISMATCH':
        raise SystemExit(2)


if __name__ == '__main__':
    main()
