"""Bound a new GPU identity to the frozen training counting policy using real images."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import tempfile

import numpy as np

from .backup_bundle import save_json
from .contracts import CLASSES, ImageEvent, digest
from .live_counts import gpu_evidence
from .sources import SourceCache, sha256_file
from .worker import YoloDetector, detector_policy


def policy_compatibility(runtime, config_path, cohort_path, reference_path, artifacts_path):
    config, _, _, nodes = detector_policy(config_path, cohort_path)
    artifacts = json.loads(Path(artifacts_path).read_text())['detector']
    expected = {Path(row['path']).name: row['sha256'] for row in artifacts['files']}
    if sha256_file(reference_path) != expected['inference_policy.json']:
        raise ValueError('REFERENCE_COUNTING_POLICY_CHECKSUM_MISMATCH')
    policy = json.loads(Path(reference_path).read_text())
    identity = runtime.get('identity', {})
    shared = ('weights_sha256', 'confidence_per_class', 'imgsz', 'rect', 'nms_iou', 'max_det')
    consistent = (all(config[key] == policy[key] for key in shared)
                  and config['model_class_names'] == [policy['class_names'][str(i)] for i in range(4)]
                  and config['weights_sha256'] == expected['best_counting.pt']
                  and config['roi_sha256'] == expected['roi_approved.json']
                  and identity.get('config') == {key: value for key, value in config.items()
                                                if key not in ('weights', 'roi')}
                  and gpu_evidence(runtime, runtime['detector_id'], nodes))
    if not consistent:
        raise ValueError('RUNTIME_AND_TRAINING_COUNTING_POLICY_MISMATCH')
    return {'historical_detector_id': artifacts['historical_detector_id'],
            'detector_id': runtime['detector_id'], 'reference_policy_sha256': expected['inference_policy.json'],
            'weights_sha256': config['weights_sha256'], 'roi_sha256': config['roi_sha256'],
            'class_order': CLASSES, 'policy_verified': True, 'node_ids': nodes}


def compare(detector, cache, samples, policy):
    if samples.get('historical_detector_id') != policy['historical_detector_id']:
        raise ValueError('REFERENCE_SAMPLE_DETECTOR_MISMATCH')
    rows = samples['samples']
    coverage = Counter(row['camera_id'] for row in rows)
    if (set(coverage) != set(policy['node_ids']) or min(coverage.values()) < 2
            or len(rows) > 512 or len({row['image_id'] for row in rows}) != len(rows)):
        raise ValueError('DETECTOR_PARITY_REQUIRES_DISTINCT_FULL_COHORT_SAMPLES')
    results = []
    for offset in range(0, len(rows), 8):
        batch = rows[offset:offset + 8]
        events = [ImageEvent.model_validate({key: row[key] for key in
                  ('image_id', 'camera_id', 'captured_at', 'image_uri', 'image_sha256', 'row_index', 'image_column')})
                  for row in batch]
        with ThreadPoolExecutor(max_workers=8) as pool:
            images = list(pool.map(cache.image, events))
        actual = detector.predict_images(events, images)
        if len(actual) != len(batch):
            raise ValueError('DETECTOR_PARITY_RESULT_CARDINALITY')
        for row, (counts, saturated) in zip(batch, actual):
            expected = np.asarray(row['counts'], float)
            observed = np.asarray(counts, float)
            if (expected.shape != (4,) or observed.shape != (4,)
                    or not np.isfinite(expected).all() or not np.isfinite(observed).all()):
                raise ValueError('DETECTOR_PARITY_INVALID_COUNTS')
            results.append({'image_id': row['image_id'], 'camera_id': row['camera_id'],
                            'image_sha256': row['image_sha256'], 'expected': expected.tolist(),
                            'actual': observed.tolist(), 'exact': bool(np.array_equal(expected, observed)),
                            'saturation_matches': bool(saturated) == bool(row['max_det_reached'])})
    delta = np.asarray([r['actual'] for r in results]) - np.asarray([r['expected'] for r in results])
    passed = all(row['exact'] and row['saturation_matches'] for row in results)
    return {**policy, 'schema_version': 1, 'passed': passed, 'samples_sha256': digest(samples),
            'inventory_id': samples['inventory_id'], 'selection': samples['selection'],
            'images': len(results), 'cameras': len(coverage), 'exact_images': sum(r['exact'] for r in results),
            'per_class_mae': np.abs(delta).mean(axis=0).tolist(),
            'max_absolute_delta': float(np.abs(delta).max()), 'samples': results,
            'scope': 'Frozen-policy compatibility on deterministic historical samples; not real-world accuracy.'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', default='config/detector-28.json')
    parser.add_argument('--cohort', default='config/cameras/cohort-28.json')
    parser.add_argument('--reference-policy', required=True)
    parser.add_argument('--artifacts-manifest', required=True)
    parser.add_argument('--samples', required=True)
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    detector = YoloDetector(args.config, args.cohort)
    policy = policy_compatibility(detector.runtime_report, args.config, args.cohort,
                                  args.reference_policy, args.artifacts_manifest)
    with tempfile.TemporaryDirectory(prefix='traffic-detector-parity-') as directory:
        result = compare(detector, SourceCache(directory, max_bytes=64 * 1024**2),
                         json.loads(Path(args.samples).read_text()), policy)
    Path(args.output).parent.mkdir(parents=True, exist_ok=True)
    save_json(args.output, result)
    print(json.dumps({key: value for key, value in result.items() if key not in ('samples', 'node_ids')}))
    if not result['passed']:
        raise SystemExit(2)


if __name__ == '__main__':
    main()
