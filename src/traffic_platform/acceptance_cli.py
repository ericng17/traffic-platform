"""CLI for isolated acceptance runs. Default invocation writes a plan without sending data."""

import argparse
import json
import math
import platform
import re
import subprocess
import uuid
from dataclasses import replace
from datetime import datetime, timezone
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path

from .acceptance import BACKLOG_COLUMNS, Benchmark, Monitor, run_benchmark, write_json
from .acceptance_metrics import CsvLog, RESOURCE_COLUMNS, timestamp
from .contracts import digest, from_legacy
from .settings import Settings
from .sources import SourceCache, manifest_rows, sha256_file
from .store import Store


def workload(path, nodes=None):
    config = json.loads(Path(path).read_text())
    acceptance = json.loads(Path(config['acceptance_manifest']).read_text())
    cohort = json.loads(Path(acceptance['cohort_manifest']).read_text())
    if digest({k: v for k, v in cohort.items() if k != 'cohort_id'}) != cohort['cohort_id']:
        raise ValueError('COHORT_CHECKSUM_MISMATCH')
    cameras = cohort['node_ids']
    if len(set(cameras)) != len(cameras) or len(cameras) != cohort['camera_count']:
        raise ValueError('INVALID_CAMERA_COHORT')
    if acceptance['aggregation_window_seconds'] != 60 or acceptance['capture_interval_seconds'] != 13:
        raise ValueError('ACCEPTANCE_WORKLOAD_MUST_BE_13_SECONDS_60_SECOND_WINDOWS')
    scale = nodes is not None and nodes != len(cameras)
    if scale:
        if not 1 <= nodes <= 10000:
            raise ValueError('INVALID_SCALE_NODE_COUNT')
        cameras = [f'benchmark-camera-{i:05d}' for i in range(nodes)]
    if not 1 <= config['batch_size'] <= 256:
        raise ValueError('INVALID_BATCH_SIZE')
    return config, acceptance, cameras, cohort['cohort_id'], scale


def source_images(path, checksum, cameras):
    if sha256_file(path) != checksum:
        raise ValueError('IMAGE_MANIFEST_CHECKSUM_MISMATCH')
    sources, identities = {camera: [] for camera in cameras}, set()
    for index, row in enumerate(manifest_rows(path)):
        if index >= 20000:
            raise ValueError('IMAGE_REPLAY_MANIFEST_LIMIT_20000')
        event = from_legacy(row)
        if event.camera_id not in sources or not event.image_sha256:
            raise ValueError('IMAGE_REPLAY_REQUIRES_COHORT_AND_PER_IMAGE_CHECKSUM')
        if event.image_id in identities:
            raise ValueError('DUPLICATE_SOURCE_IMAGE_ID')
        identities.add(event.image_id)
        sources[event.camera_id].append(event)
    if any(not rows for rows in sources.values()):
        raise ValueError('IMAGE_REPLAY_MANIFEST_MUST_COVER_ENTIRE_COHORT')
    return sources


def environment():
    packages = {}
    for name in ('traffic-platform', 'psycopg', 'confluent-kafka', 'torch', 'ultralytics', 'Pillow'):
        try:
            packages[name] = version(name)
        except PackageNotFoundError:
            packages[name] = None
    try:
        commit = subprocess.run(['git', 'rev-parse', 'HEAD'], capture_output=True, text=True,
                                timeout=3, check=True).stdout.strip()
        dirty = bool(subprocess.run(['git', 'status', '--porcelain'], capture_output=True,
                                   text=True, timeout=3, check=True).stdout)
    except (OSError, subprocess.SubprocessError):
        commit, dirty = None, None
    files = ['acceptance.py', 'acceptance_cli.py', 'acceptance_metrics.py', 'worker.py', 'streaming.py']
    return {'python': platform.python_version(), 'packages': packages, 'commit': commit, 'worktree_dirty': dirty,
            'source_sha256': {name: sha256_file(Path(__file__).with_name(name)) for name in files}}


def parser():
    result = argparse.ArgumentParser(description=__doc__)
    result.add_argument('--config', default='config/benchmark-28.json')
    result.add_argument('--mode', choices=['counts', 'images-gpu'], default='counts')
    result.add_argument('--nodes', type=int, help='counts scale only; synthetic node IDs when different from cohort')
    result.add_argument('--duration-seconds', type=float)
    result.add_argument('--interval-seconds', type=float)
    result.add_argument('--drain-timeout-seconds', type=float)
    result.add_argument('--sample-interval-seconds', type=float)
    result.add_argument('--run-id')
    result.add_argument('--output-root', default='data/validation')
    result.add_argument('--execute', action='store_true', help='otherwise write NOT_RUN plan; no DB or network')
    result.add_argument('--image-manifest')
    result.add_argument('--image-manifest-sha256')
    result.add_argument('--detector-config', default='config/detector-28.json')
    result.add_argument('--cache-state', choices=['cold', 'warm'], default='cold')
    result.add_argument('--cache-dir')
    result.add_argument('--container', action='append', default=[])
    result.add_argument('--consumer-group', action='append', default=[])
    return result


def main(argv=None):
    command = parser()
    args = command.parse_args(argv)
    config, acceptance, cameras, cohort_id, scale = workload(args.config, args.nodes)
    duration = args.duration_seconds if args.duration_seconds is not None else config['duration_seconds']
    interval = args.interval_seconds if args.interval_seconds is not None else acceptance['capture_interval_seconds']
    drain = args.drain_timeout_seconds if args.drain_timeout_seconds is not None else config['drain_timeout_seconds']
    sample = args.sample_interval_seconds if args.sample_interval_seconds is not None else config['sample_interval_seconds']
    if not all(math.isfinite(v) and v > 0 for v in (duration, interval, drain, sample)):
        command.error('durations/intervals must be finite and positive')
    if len(args.consumer_group) > 4 or len(args.container) > 32:
        command.error('at most four consumer groups and 32 container names per sampler')
    if args.mode == 'images-gpu' and scale:
        command.error('image/GPU mode requires the camera cohort, not synthetic scale nodes')
    run_id = args.run_id or 'acceptance-' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ-') + uuid.uuid4().hex[:8]
    if not re.fullmatch(r'[A-Za-z0-9_-]{1,100}', run_id):
        command.error('run-id must be 1..100 ASCII letters, digits, underscores or hyphens')
    output = Path(args.output_root) / run_id
    output.mkdir(parents=True, exist_ok=False)
    manifest = {'schema_version': 1, 'run_id': run_id, 'mode': args.mode, 'fixture': args.mode == 'counts',
                'lane': 'backfill', 'camera_ids': cameras, 'cohort_id': cohort_id, 'synthetic_scale_nodes': scale,
                'cadence_override': interval != acceptance['capture_interval_seconds'],
                'duration_seconds': duration, 'interval_seconds': interval, 'drain_timeout_seconds': drain,
                'aggregation_window_seconds': acceptance['aggregation_window_seconds'],
                'sample_interval_seconds': sample, 'batch_size': config['batch_size'],
                'expected_events': len(cameras) * math.ceil(duration / interval),
                'nominal_events_per_second': len(cameras) / interval,
                'detector_id': 'acceptance-' + digest([run_id, args.mode]),
                'thresholds': config['thresholds'], 'thresholds_confirmed': config['thresholds_confirmed'],
                'created_at': timestamp(), 'started_at': timestamp(), 'environment': environment(),
                'config_sha256': sha256_file(args.config), 'cache_state': args.cache_state,
                'acceptance_manifest_sha256': sha256_file(config['acceptance_manifest']),
                'monitored_containers': args.container, 'kafka_consumer_groups': args.consumer_group,
                'measurement_scope': 'count outbox -> Kafka -> external Spark -> PG minutes; '
                                     'images-gpu adds direct replay download/decode/YOLO before count outbox',
                'excluded': ['live capture/upload', 'Kafka images transport', 'forecast/API latency',
                             'model accuracy', 'HF lake readback/restore acceptance']}
    write_json(output / 'run_manifest.json', manifest)
    not_run, detector, sources, cache = 'EXECUTE_NOT_REQUESTED', None, None, None
    try:
        if args.execute and args.mode == 'images-gpu':
            try:
                import torch
            except ImportError:
                not_run = 'GPU_DEPENDENCIES_UNAVAILABLE'
            else:
                if not torch.cuda.is_available():
                    not_run = 'GPU_NOT_AVAILABLE'
                elif not args.image_manifest or not args.image_manifest_sha256:
                    not_run = 'CHECKSUM_PINNED_IMAGE_MANIFEST_REQUIRED'
                else:
                    from .worker import YoloDetector
                    sources = source_images(args.image_manifest, args.image_manifest_sha256, cameras)
                    detector = YoloDetector(args.detector_config)
                    manifest.update(source_detector_id=detector.detector_id,
                                    detector_id=digest([run_id, detector.detector_id]),
                                    image_manifest_sha256=args.image_manifest_sha256,
                                    detector_config_sha256=sha256_file(args.detector_config),
                                    unique_source_images=sum(map(len, sources.values())),
                                    unique_image_checksums=len({e.image_sha256 for rows in sources.values() for e in rows}),
                                    unique_source_uris=len({e.image_uri for rows in sources.values() for e in rows}))
                    manifest['gpu_runtime'] = {'cuda': torch.version.cuda, 'torch': torch.__version__,
                                               'device_name': torch.cuda.get_device_name(0),
                                               'device_count': torch.cuda.device_count()}
                    write_json(output / 'source_provenance.json',
                               [e.model_dump(mode='json') for rows in sources.values() for e in rows])
                    cache_dir = Path(args.cache_dir) if args.cache_dir else output / 'image-cache'
                    if args.cache_state == 'cold' and cache_dir.exists() and any(cache_dir.iterdir()):
                        raise ValueError('COLD_CACHE_MUST_BE_EMPTY')
                    cache = SourceCache(cache_dir)
                    if args.cache_state == 'warm':
                        for rows in sources.values():
                            for source in rows:
                                cache.image(source)
                        for rows in sources.values():
                            for source in rows:
                                checksum = source.image_sha256 if source.row_index is None else None
                                target = cache.directory / (digest([source.image_uri, checksum]) + '.blob')
                                if source.image_uri.startswith('hf://') and not target.exists():
                                    raise ValueError('WARM_CACHE_CANNOT_HOLD_WORKING_SET')
                    not_run = None
        elif args.execute:
            not_run = None
        write_json(output / 'run_manifest.json', manifest)
        if not_run:
            result = {'run_id': run_id, 'status': 'NOT_RUN', 'reason': not_run}
            for name in ('coverage.json', 'latency.json', 'correctness.json'):
                write_json(output / name, result)
            CsvLog(output / 'backlog.csv', BACKLOG_COLUMNS).close()
            CsvLog(output / 'resources.csv', RESOURCE_COLUMNS).close()
        else:
            settings = replace(Settings.env(), lane='backfill')
            manifest['runtime_settings'] = {name: getattr(settings, name) for name in (
                'lane', 'partitions', 'spark_partitions', 'trigger_seconds', 'max_offsets_per_trigger',
                'finalize_delay_seconds')}
            manifest['aggregation_engine'] = 'external_worker_not_attested_by_runner'
            store = Store(settings.database_url)
            store.migrate()
            benchmark = Benchmark(store, settings, manifest, output)
            monitor = Monitor(benchmark, sample, args.container, args.consumer_group)
            result = run_benchmark(benchmark, duration, interval, drain, monitor, detector, sources, cache,
                                   config['batch_size'])
    except ImportError:
        result = {'run_id': run_id, 'status': 'NOT_RUN', 'reason': 'GPU_DEPENDENCIES_UNAVAILABLE'}
    except Exception as error:
        code = str(error) if re.fullmatch(r'[A-Z][A-Z0-9_]{1,99}', str(error)) else type(error).__name__
        result = {'run_id': run_id, 'status': 'FAIL', 'error': code}
        write_json(output / 'correctness.json', result)
    for name in ('coverage.json', 'latency.json', 'correctness.json'):
        if not (output / name).exists():
            write_json(output / name, {'run_id': run_id, 'status': 'NOT_RUN',
                                      'reason': result.get('error') or result.get('reason')})
    for name, columns in [('backlog.csv', BACKLOG_COLUMNS), ('resources.csv', RESOURCE_COLUMNS)]:
        if not (output / name).exists():
            CsvLog(output / name, columns).close()
    write_json(output / 'result.json', result)
    (output / 'summary.md').write_text(
        f"# {run_id}\n\nStatus: **{result['status']}**\n\nMode: {args.mode}; cameras: {len(cameras)}; "
        f"cadence: {interval}s; duration: {duration}s.\n\n"
        f"Reason: {result.get('error') or result.get('reason') or 'scoped correctness checks completed'}.\n\n"
        "Full live/GPU/forecast acceptance is separate from counts fixture results.\n")
    print(json.dumps(result), flush=True)
    return 1 if result['status'] == 'FAIL' else 2 if result['status'] == 'NOT_RUN' and args.execute else 0


if __name__ == '__main__':
    raise SystemExit(main())
