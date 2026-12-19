"""Create a new deployment bundle after detector and preprocessing compatibility checks."""

import argparse
import json
from pathlib import Path
import shutil
import time

import numpy as np

from .backup_bundle import save_json
from .bundles import Bundle
from .contracts import canonical, digest, utc
from .live_counts import gpu_evidence
from .preprocessing import CausalPreprocessor
from .sources import sha256_file


def preprocessing_identity(bundle):
    return digest({'node_ids': bundle.manifest['node_ids'],
                   'mean': bundle.arrays['mean'].tolist(), 'std': bundle.arrays['std'].tolist(),
                   'parameters': bundle.parameters,
                   'implementation': sha256_file(Path(__file__).with_name('preprocessing.py'))})


def verify_preprocessing(bundle, dataset):
    dataset = Path(dataset)
    metadata = json.loads((dataset / 'metadata.json').read_text())
    for name, item in metadata['files'].items():
        if Path(name).name != name or sha256_file(dataset / name) != item['sha256']:
            raise ValueError('BINDING_TRAINING_DATA_CHECKSUM_MISMATCH')
    if metadata['dataset_id'] != bundle.manifest['dataset_id'] or metadata['node_ids'] != bundle.manifest['node_ids']:
        raise ValueError('BINDING_DATASET_NODE_ORDER_MISMATCH')
    with np.load(dataset / 'dataset.npz', allow_pickle=False) as archive:
        data = {key: archive[key] for key in archive.files}
    if (data['node_ids'].tolist() != bundle.manifest['node_ids']
            or not np.array_equal(data['mean'], bundle.arrays['mean'])
            or not np.array_equal(data['std'], bundle.arrays['std'])):
        raise ValueError('BINDING_TRAINING_SCALER_MISMATCH')
    processor = CausalPreprocessor(bundle.manifest['node_ids'], data['mean'], data['std'], bundle.parameters)
    max_delta = 0.
    observed_match = age_match = True
    for i, clock in enumerate(data['clock']):
        actual, quality = processor.step(int(clock), data['targets'][i])
        max_delta = max(max_delta, float(np.max(np.abs(actual - data['inputs'][i]))))
        observed_match &= bool(np.array_equal(quality[:, 0].astype(bool), data['observed_mask'][i]))
        age_match &= bool(np.array_equal(np.minimum(processor.age, 1440),
                                       np.minimum(data['missing_age_minutes'][i], 1440)))
    return {'schema_version': 1, 'passed': max_delta <= 1e-4 and observed_match and age_match,
            'dataset_id': metadata['dataset_id'], 'dataset_sha256': metadata['files']['dataset.npz']['sha256'],
            'preprocessing_identity': preprocessing_identity(bundle), 'minutes': len(data['clock']),
            'cameras': len(bundle.manifest['node_ids']), 'max_absolute_delta': max_delta,
            'observed_mask_matches': observed_match, 'missing_age_matches': age_match,
            'frozen_parameters': True, 'fitted_live_parameters': False}


def bind_bundle(source, output, runtime, compatibility, preprocessing, live_start):
    source, output = Path(source), Path(output)
    bundle = Bundle(source)
    m = bundle.manifest
    start = int(utc(live_start).timestamp()) // 60 * 60
    if m['fixture'] or output.exists() and any(output.iterdir()):
        raise ValueError('LIVE_BINDING_REQUIRES_REAL_SOURCE_AND_EMPTY_OUTPUT')
    if (not compatibility.get('passed') or not compatibility.get('policy_verified')
            or compatibility.get('historical_detector_id') != m['detector_id']
            or compatibility.get('node_ids') != m['node_ids']
            or compatibility.get('images', 0) < 2 * len(m['node_ids'])
            or compatibility.get('exact_images') != compatibility['images']
            or compatibility.get('max_absolute_delta') != 0
            or not gpu_evidence(runtime, compatibility['detector_id'], m['node_ids'])):
        raise ValueError('LIVE_BINDING_REQUIRES_VERIFIED_GPU_COUNTING_PARITY')
    if (not preprocessing.get('passed') or preprocessing.get('dataset_id') != m['dataset_id']
            or preprocessing.get('preprocessing_identity') != preprocessing_identity(bundle)):
        raise ValueError('LIVE_BINDING_REQUIRES_FROZEN_PREPROCESSING_PARITY')
    if start < m['bootstrap_clock'] or start > int(time.time() // 60) * 60:
        raise ValueError('LIVE_BINDING_BOOTSTRAP_REQUIRES_PAST_MINUTE_AFTER_SOURCE')
    # Advance across the unobserved gap once, outside the serving transaction. This retains
    # causal decay and seasonal fallback without replaying weeks of empty minutes on corrections.
    processor = bundle.preprocessor()
    window = list(bundle.bootstrap['window'])
    quality = list(bundle.bootstrap['quality'])
    for tick in range(m['bootstrap_clock'] + 60, start + 1, 60):
        x, q = processor.step(tick, np.full((len(m['node_ids']), 4), np.nan))
        window.append(x.tolist())
        quality.append(q.tolist())
        window = window[-m['kwargs']['history']:]
        quality = quality[-m['kwargs']['history']:]
    output.mkdir(parents=True, exist_ok=True)
    for name in m['files']:
        shutil.copyfile(source / name, output / name)
    bootstrap = {'filter': processor.snapshot(), 'window': window, 'quality': quality, 'clock': start}
    (output / 'bootstrap.json').write_text(canonical(bootstrap))
    save_json(output / 'detector-compatibility.json', compatibility)
    save_json(output / 'preprocessing-parity.json', preprocessing)
    save_json(output / 'detector-runtime.json', runtime)
    manifest = {key: value for key, value in m.items() if key != 'model_id'}
    manifest.update(detector_id=runtime['detector_id'], bootstrap_clock=start)
    manifest['files'] = {name: sha256_file(output / name) for name in
                         (*m['files'], 'detector-compatibility.json', 'preprocessing-parity.json', 'detector-runtime.json')}
    manifest['binding'] = {'schema_version': 1, 'source_model_id': m['model_id'],
                           'historical_detector_id': m['detector_id'],
                           'source_bootstrap_clock': m['bootstrap_clock'], 'live_start': utc(live_start).isoformat(),
                           'bootstrap_gap_policy': 'no observations; causal decay then frozen seasonal fallback',
                           'detector_compatibility_sha256': manifest['files']['detector-compatibility.json'],
                           'preprocessing_identity': preprocessing['preprocessing_identity'],
                           'training_repeated': False}
    manifest['model_id'] = digest(manifest)
    save_json(output / 'bundle.json', manifest)
    # Check exact unchanged parameter arrays and checkpoint bytes through the regular loader.
    candidate = Bundle(output)
    if (candidate.manifest['files']['model.pt'] != m['files']['model.pt']
            or candidate.manifest['graph_id'] != m['graph_id']):
        raise ValueError('LIVE_BINDING_CHANGED_MODEL_OR_GRAPH')
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', required=True)
    parser.add_argument('--output', required=True)
    parser.add_argument('--dataset', required=True)
    parser.add_argument('--runtime', required=True)
    parser.add_argument('--compatibility', required=True)
    parser.add_argument('--live-start', required=True)
    args = parser.parse_args()
    import torch
    torch.set_num_threads(1)
    preprocessing = verify_preprocessing(Bundle(args.source), args.dataset)
    manifest = bind_bundle(args.source, args.output, json.loads(Path(args.runtime).read_text()),
                           json.loads(Path(args.compatibility).read_text()), preprocessing, args.live_start)
    print(json.dumps({'kind': manifest['kind'], 'model_id': manifest['model_id'],
                      'detector_id': manifest['detector_id'], 'preprocessing': preprocessing}))


if __name__ == '__main__':
    main()
