"""Frozen-checkpoint accuracy on chronological observed labels, never a training entrypoint."""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import platform
import subprocess
import time

import numpy as np

from .contracts import CLASSES
from .sources import sha256_file
from .training.metrics import Metrics
from .training.common import write_json

KINDS = ('stgcn', 'dcrnn', 'graphwavenet')
LEADS = (15, 30, 60)


def frozen_profiles(parameters, nodes, clocks):
    """Vectorized form of CausalPreprocessor.profile; accepts B,H UTC minute ends."""
    bins = np.stack([parameters[node]['profile_bins'] for node in nodes], axis=2)
    local = np.asarray(clocks, np.int64) + 7 * 3600 - 30
    day = (((local // 86400 + 3) % 7) >= 5).astype(int)
    coordinate = (local % 86400) / 900 - .5
    lo = np.floor(coordinate).astype(int)
    fraction = (coordinate - lo)[..., None, None]
    return np.maximum(0, (1 - fraction) * bins[day, lo % 96] + fraction * bins[day, (lo + 1) % 96])


class Scoreboard:
    def __init__(self, nodes, horizon=60):
        self.nodes = list(nodes)
        self.global_metrics = Metrics(range(1, horizon + 1))
        self.camera_metrics = [Metrics([h for h in LEADS if h <= horizon]) for _ in nodes]
        self.windows = 0

    def update(self, prediction, truth, mask):
        prediction, truth, mask = np.asarray(prediction), np.asarray(truth), np.asarray(mask)
        if (prediction.shape != truth.shape or mask.shape != truth.shape or truth.ndim != 4
                or truth.shape[2:] != (len(self.nodes), 4) or mask.dtype != bool):
            raise ValueError('EVALUATION_SHAPE_OR_MASK_MISMATCH')
        if (not np.isfinite(prediction).all() or not np.isfinite(truth[mask]).all()
                or (truth[mask] < 0).any() or (prediction < 0).any()):
            raise ValueError('EVALUATION_REQUIRES_FINITE_NONNEGATIVE_PREDICTIONS_AND_OBSERVED_LABELS')
        self.global_metrics.update(prediction, truth, mask)
        for index, metric in enumerate(self.camera_metrics):
            metric.update(prediction[:, :, index:index + 1], truth[:, :, index:index + 1],
                          mask[:, :, index:index + 1])
        self.windows += len(prediction)

    def result(self):
        horizons = self.global_metrics.result(CLASSES)
        selected = [horizons[str(h)]['total_vehicles']['mae'] for h in LEADS if str(h) in horizons]
        return {'windows': self.windows, 'horizons_minutes': horizons,
                'mean_total_mae_15_30_60': float(np.mean(selected)) if selected and all(x is not None for x in selected)
                                        else None,
                'by_camera': {node: metric.result(CLASSES) for node, metric in zip(self.nodes, self.camera_metrics)}}


def verify_model_checkpoint(bundle, kind, manifest_path):
    import torch
    manifest_path = Path(manifest_path)
    artifact = json.loads(manifest_path.read_text())
    record = next(m for m in artifact['models'] if m['kind'] == kind)['checkpoint']
    path = manifest_path.resolve().parent.parent / record['path']
    if sha256_file(path) != record['sha256']:
        raise ValueError('EVALUATION_CHECKPOINT_CHECKSUM_MISMATCH')
    saved = torch.load(path, map_location='cpu', weights_only=True)
    config = saved['config']
    if config['mode'] != 'full' or config['dataset_id'] != bundle.manifest['dataset_id']:
        raise ValueError('EVALUATION_REQUIRES_FULL_MATCHING_CHECKPOINT')
    actual = bundle.model.state_dict()
    if set(actual) != set(saved['model']) or any(not torch.equal(actual[name].cpu(), saved['model'][name].cpu())
                                              for name in actual):
        raise ValueError('EVALUATION_BUNDLE_AND_CHECKPOINT_PARAMETERS_DIFFER')
    return {'checkpoint_sha256': record['sha256'], 'best_epoch_one_based': saved['best_epoch'] + 1,
            'validation_selection_score': saved['best_score'], 'model_weights_verified': True}


def historical(dataset, bundles, artifact_manifest, output, batch_size=8, threads=2):
    import torch
    from torch.utils.data import DataLoader
    from .bundles import Bundle
    from .training.data import load_dataset, Windows

    if not 1 <= batch_size <= 64 or not 1 <= threads <= 4:
        raise ValueError('INVALID_OFFLINE_EVALUATION_BUDGET')
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    torch.set_num_threads(threads)
    data, metadata = load_dataset(dataset)
    windows = Windows(data, metadata, 'test', history=60, horizon=60)
    loader = DataLoader(windows, batch_size=batch_size, shuffle=False, num_workers=0)
    nodes, horizon = metadata['node_ids'], 60
    baseline_scores = {name: Scoreboard(nodes, horizon) for name in ('persistence_repaired_input', 'seasonal_train_only')}
    reports = {}
    began = time.perf_counter()
    for kind in KINDS:
        bundle = Bundle(Path(bundles) / kind)
        m = bundle.manifest
        if (m['fixture'] or m['kind'] != kind or m['node_ids'] != nodes
                or m['dataset_id'] != metadata['dataset_id'] or m['class_order'] != CLASSES
                or m['kwargs']['history'] != 60 or m['kwargs']['horizon'] != 60 or m['quality_features']):
            raise ValueError('EVALUATION_EXPECTS_THE_FROZEN_THREE_28_CAMERA_BUNDLES')
        if not np.array_equal(bundle.arrays['mean'], data['mean']) or not np.array_equal(bundle.arrays['std'], data['std']):
            raise ValueError('EVALUATION_TRAINING_SCALER_MISMATCH')
        provenance = verify_model_checkpoint(bundle, kind, artifact_manifest)
        scores, model_began = Scoreboard(nodes, horizon), time.perf_counter()
        with torch.inference_mode():
            for batch_index, (x, _, mask, _, origins) in enumerate(loader):
                normalized = bundle.model(x)
                if tuple(normalized.shape) != (len(origins), horizon, len(nodes), 4):
                    raise ValueError('EVALUATION_MODEL_OUTPUT_SHAPE_MISMATCH')
                prediction = np.maximum(0, normalized.numpy() * data['std'] + data['mean'])
                indexes = origins.numpy()[:, None] + np.arange(1, horizon + 1)
                if indexes.min() < metadata['splits']['test'][0] or indexes.max() >= metadata['splits']['test'][1]:
                    raise ValueError('EVALUATION_TARGET_ESCAPES_TEST_SPLIT')
                truth, good = data['targets'][indexes], mask.numpy()
                scores.update(prediction, truth, good)
                if kind == KINDS[0]:
                    last = np.maximum(0, data['inputs'][origins.numpy()] * data['std'] + data['mean'])
                    persistence = np.broadcast_to(last[:, None], truth.shape)
                    seasonal = frozen_profiles(bundle.parameters, nodes, data['clock'][indexes])
                    baseline_scores['persistence_repaired_input'].update(persistence, truth, good)
                    baseline_scores['seasonal_train_only'].update(seasonal, truth, good)
                if batch_index % 50 == 0:
                    print(json.dumps({'phase': 'historical_test', 'model': kind,
                                      'windows_done': scores.windows, 'windows_total': len(windows)}), flush=True)
        reports[kind] = {**scores.result(), **provenance, 'model_id': m['model_id'], 'graph_id': m['graph_id'],
                         'detector_id': m['detector_id'], 'model_file_sha256': m['files']['model.pt'],
                         'evaluation_seconds': time.perf_counter() - model_began}
        if scores.windows != len(windows):
            raise ValueError('EVALUATION_DID_NOT_FINISH_FULL_TEST')
        write_json(output / (kind + '-test.json'), reports[kind])
        print(json.dumps({'phase': 'model_complete', 'model': kind,
                          'test_mean_total_mae_15_30_60': reports[kind]['mean_total_mae_15_30_60']}), flush=True)
    baselines = {name: score.result() for name, score in baseline_scores.items()}
    for model in reports.values():
        for h in ('15', '30', '60'):
            n = model['horizons_minutes'][h]['total_vehicles']['n']
            if any(base['horizons_minutes'][h]['total_vehicles']['n'] != n for base in baselines.values()):
                raise ValueError('EVALUATION_MODELS_AND_BASELINES_HAVE_DIFFERENT_LABEL_COVERAGE')
    start, stop = metadata['splits']['test']
    possible = stop - 60 - max(59, start - 1)
    result = {'schema_version': 1, 'complete': True, 'training_repeated': False,
              'evaluated_at': datetime.now(timezone.utc).isoformat(), 'dataset_id': metadata['dataset_id'],
              'dataset_sha256': metadata['files']['dataset.npz']['sha256'],
              'dataset_metadata_sha256': sha256_file(Path(dataset) / 'metadata.json'),
              'test_split': [start, stop], 'history_minutes': 60, 'horizon_minutes': 60,
              'test_windows': len(windows), 'possible_windows': possible,
              'windows_without_any_scoreable_future_label': possible - len(windows),
              'first_origin_utc': datetime.fromtimestamp(int(data['clock'][windows.origins[0]]), timezone.utc).isoformat(),
              'last_origin_utc': datetime.fromtimestamp(int(data['clock'][windows.origins[-1]]), timezone.utc).isoformat(),
              'class_order': CLASSES, 'models': reports, 'baselines': baselines,
              'runtime': {'torch': torch.__version__, 'python': platform.python_version(),
                          'threads': threads, 'device': 'cpu', 'batch_size': batch_size},
              'wall_seconds': time.perf_counter() - began,
              'evaluator_sha256': sha256_file(Path(__file__)),
              'protocol': 'All frozen test windows with any eligible future label; no refit or test tuning; '
                          'MAE/RMSE/WAPE retain real zeros, MAPE is explicitly nonzero-only. '
                          'Targets are mean YOLO vehicle presence in ROI, not human-labelled crossing flow.'}
    try:
        result['git_head'] = subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip()
    except (OSError, subprocess.CalledProcessError):
        result['git_head'] = None
    write_json(output / 'historical-evaluation.json', result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dataset', default='artifacts/datasets/yolov8-28cam-1min-v1')
    parser.add_argument('--bundles', default='artifacts/live-28-20261220')
    parser.add_argument('--artifact-manifest', default='config/artifacts-28.json')
    parser.add_argument('--output', required=True)
    parser.add_argument('--batch-size', type=int, default=8)
    parser.add_argument('--threads', type=int, default=2)
    args = parser.parse_args()
    result = historical(args.dataset, args.bundles, args.artifact_manifest, args.output, args.batch_size, args.threads)
    print(json.dumps({'complete': result['complete'], 'test_windows': result['test_windows'],
                      'wall_seconds': result['wall_seconds']}))


if __name__ == '__main__':
    main()
