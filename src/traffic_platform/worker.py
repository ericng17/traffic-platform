import json
import inspect
import math
import re
import signal
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor

from confluent_kafka import Consumer

from .contracts import CLASSES, CountEvent, ImageEvent, digest, utc
from .roi import ROI
from .sources import SourceCache, sha256_file


def detector_policy(path, cohort_path=None):
    path = Path(path).resolve()
    config = json.loads(path.read_text())
    required = {'weights', 'weights_sha256', 'roi', 'roi_sha256', 'model_class_names',
                'model_class_to_output', 'confidence_per_class', 'imgsz', 'nms_iou', 'max_det', 'rect'}
    if set(config) != required:
        raise ValueError('DETECTOR_POLICY_FIELDS_REQUIRED')
    artifacts = {key: (path.parent / config[key]).resolve() for key in ('weights', 'roi')}
    if any(sha256_file(value) != config[key + '_sha256'] for key, value in artifacts.items()):
        raise ValueError('DETECTOR_ARTIFACT_CHECKSUM_MISMATCH')
    mapping = config['model_class_to_output']
    names = config['model_class_names']
    aliases = {'car': 2, 'motorcycle': 0, '2-wheel vehicles': 0, 'bus': 1, 'truck': 3}
    if (len(names) != 4 or len(mapping) != 4 or sorted(mapping) != list(range(4))
            or any(aliases.get(name) != output for name, output in zip(names, mapping))):
        raise ValueError('DETECTOR_CLASS_MAPPING_MISMATCH')
    thresholds = config['confidence_per_class']
    if (set(thresholds) != {'0', '1', '2', '3'} or any(type(v) not in (int, float)
            or not math.isfinite(v) or not 0 <= v <= 1 for v in thresholds.values())):
        raise ValueError('DETECTOR_CONFIDENCE_INVALID')
    if (type(config['imgsz']) is not int or not 32 <= config['imgsz'] <= 2048
            or type(config['max_det']) is not int or not 1 <= config['max_det'] <= 10000
            or type(config['rect']) is not bool or type(config['nms_iou']) not in (int, float)
            or not math.isfinite(config['nms_iou']) or not 0 < config['nms_iou'] <= 1):
        raise ValueError('DETECTOR_NUMERIC_POLICY_INVALID')
    roi = ROI(json.loads(artifacts['roi'].read_text()))
    nodes = None
    if cohort_path:
        cohort = json.loads(Path(cohort_path).read_text())
        identity = cohort.pop('cohort_id')
        nodes = cohort['node_ids']
        if (digest(cohort) != identity or not nodes or len(set(nodes)) != len(nodes)
                or cohort['camera_count'] != len(nodes)):
            raise ValueError('DETECTOR_COHORT_CHECKSUM_MISMATCH')
        for node in nodes:
            roi.require(node)
    return config, artifacts, roi, nodes


@contextmanager
def cache_lease(directory):
    import fcntl
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    with open(directory / '.worker.lock', 'a') as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError('WORKER_CACHE_ALREADY_OWNED') from None
        try:
            # Only a worker-owned cache is swept; images in Bronze/spool are never touched.
            for partial in directory.glob('*.partial'):
                partial.unlink()
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


class FixtureDetector:
    """Explicit smoke-only backend. Never loaded by the real detector configuration."""
    detector_id = "fixture-v1"

    def predict(self, events, cache):
        result = []
        for event in events:
            image = cache.image(event)
            result.append([2, 0, 1, 0] if image.getpixel((0, 0))[0] > 100 else [0, 0, 0, 0])
        return result


class YoloDetector:
    def __init__(self, path, cohort_path=None):
        config, artifacts, self.roi, self.node_ids = detector_policy(path, cohort_path)
        import torch
        from ultralytics import YOLO
        if not torch.cuda.is_available():
            raise ValueError("YOLO_REQUIRES_GPU: use GPU server; fixture mode is explicit")
        self.config = SimpleNamespace(**config)
        self.model = YOLO(str(artifacts['weights']), task="detect")
        if len(self.model.names) != 4:
            raise ValueError('DETECTOR_REQUIRES_FOUR_MODEL_CLASSES')
        names = [self.model.names[i] for i in range(4)]
        mapping = config["model_class_to_output"]
        aliases = {"car": 2, "motorcycle": 0, "2-wheel vehicles": 0, "bus": 1, "truck": 3}
        if names != config["model_class_names"] or sorted(mapping) != list(range(4)):
            raise ValueError("DETECTOR_CLASS_MAPPING_MISMATCH")
        if any(aliases.get(name) != output for name, output in zip(names, mapping)):
            raise ValueError("DETECTOR_CLASS_MEANING_MISMATCH")
        if set(config["confidence_per_class"]) != {"0", "1", "2", "3"}:
            raise ValueError("confidence_per_class must cover all model classes")
        if not all(0 <= x <= 1 for x in config["confidence_per_class"].values()):
            raise ValueError("invalid confidence threshold")
        import ultralytics
        self.identity = {
            'identity_schema_version': 2,
            "config": {k: v for k, v in config.items() if k not in ("weights", "roi")},
            "torch": torch.__version__, "ultralytics": ultralytics.__version__,
            "precision": "fp32", "class_order": CLASSES,
            # Transport/retry changes must not silently create a new counting policy.
            "detector_code": digest(inspect.getsource(YoloDetector)),
            'policy_validation_code': digest(inspect.getsource(detector_policy)),
            'image_decode_code': digest(inspect.getsource(SourceCache._image)),
            "roi_code": sha256_file(Path(__file__).with_name("roi.py")),
        }
        self.detector_id = digest(self.identity)
        self.runtime_report = {'detector_id': self.detector_id, 'identity': self.identity,
                               'backend': 'ultralytics-yolo', 'device': 'cuda:0',
                               'gpu': torch.cuda.get_device_name(0), 'gpu_available': True,
                               'cohort_camera_ids': self.node_ids,
                               'historical_detector_id_reused': False}

    def predict_images(self, events, images):
        import numpy as np
        cfg = self.config
        for event, image in zip(events, images):
            self.roi.check_size(event.camera_id, *image.size)
        results = self.model.predict(
            [np.asarray(image)[:, :, ::-1].copy() for image in images],
            device=0, imgsz=cfg.imgsz, conf=min(cfg.confidence_per_class.values()), iou=cfg.nms_iou,
            max_det=cfg.max_det, classes=[0, 1, 2, 3], rect=cfg.rect, half=False,
            agnostic_nms=False, augment=False, batch=len(images), verbose=False,
        )
        counts = []
        for event, image, result in zip(events, images, results):
            detections = []
            for xyxy, cls, confidence in zip(result.boxes.xyxy.cpu().tolist(),
                                             result.boxes.cls.cpu().tolist(),
                                             result.boxes.conf.cpu().tolist()):
                cls = int(cls)
                if confidence >= cfg.confidence_per_class[str(cls)]:
                    detections.append([*xyxy, cfg.model_class_to_output[cls], confidence])
            # Preserve the training policy: counts remain observations; saturation is explicit.
            counts.append((self.roi.counts(event.camera_id, image.size, detections),
                           len(result.boxes) >= cfg.max_det))
        return counts


def process_images(store, settings, detector, events, cache, report=None, download_workers=4,
                   measure_timings=False, on_progress=None):
    began = time.monotonic()
    if on_progress:
        on_progress('dedup_read')
    unique = {}
    for event in events:
        if event.image_id in unique and unique[event.image_id] != event:
            raise ValueError('IMAGE_BATCH_ID_COLLISION')
        unique[event.image_id] = event
    events = list(unique.values())
    ids = {digest([event.image_id, detector.detector_id]): event.image_id for event in events}
    with store.connect() as conn:
        known = {row['event_id'] for row in conn.execute(
            'SELECT event_id FROM image_count_records WHERE lane=%s AND event_id=ANY(%s) '
            'UNION ALL SELECT substring(event_id from 7) AS event_id FROM outbox '
            'WHERE lane=%s AND event_id=ANY(%s)',
            (settings.lane, list(ids), settings.lane, ['count:' + event_id for event_id in ids]),
        ).fetchall()}
    pending = [event for event in events if digest([event.image_id, detector.detector_id]) not in known]
    checked = time.monotonic()
    if report is not None:
        report.update(received=len(events), skipped=len(events) - len(pending), inferred=0, submitted=0)
    if on_progress:
        on_progress('download_decode')
    decoded, valid, results = [], [], {}
    def decode(event):
        try:
            image = cache.image(event)
            if isinstance(detector, YoloDetector):
                detector.roi.check_size(event.camera_id, *image.size)
            return image
        except (ValueError, FileNotFoundError) as error:
            return error
    with ThreadPoolExecutor(max_workers=download_workers) as pool:
        for event, value in zip(pending, pool.map(decode, pending)):
            if isinstance(value, Exception):
                results[event.image_id] = value
            else:
                decoded.append(value)
                valid.append(event)
    downloaded = time.monotonic()
    if on_progress:
        on_progress('inference')
    if valid:
        if isinstance(detector, FixtureDetector):
            values = [[2, 0, 1, 0] if image.getpixel((0, 0))[0] > 100 else [0, 0, 0, 0]
                      for image in decoded]
        else:
            # GPU/network failures abort the batch; raw offsets remain uncommitted for retry.
            values = detector.predict_images(valid, decoded)
        if len(values) != len(valid):
            raise ValueError('DETECTOR_BATCH_RESULT_CARDINALITY')
        results.update({event.image_id: value for event, value in zip(valid, values)})
    inferred = time.monotonic()
    count_events = []
    for event in pending:
        value = results[event.image_id]
        failed = isinstance(value, Exception)
        saturated = False
        if not failed and isinstance(value, tuple):
            value, saturated = value
        count = CountEvent(
            event_id=digest([event.image_id, detector.detector_id]), image_id=event.image_id,
            camera_id=event.camera_id, captured_at=event.captured_at, detector_id=detector.detector_id,
            status="error" if failed else "ok", counts=None if failed else value,
            error=str(value)[:500] if failed else None,
            max_det_reached=saturated,
        )
        count_events.append(("count:" + count.event_id, settings.topic("counts"),
                             event.camera_id, count.model_dump(mode="json")))
    if on_progress:
        on_progress('enqueue_counts')
    with store.connect() as conn:
        store.enqueue_many(conn, settings.lane, count_events)
    if report is not None:
        report.update(inferred=len(valid), submitted=len(pending))
        if measure_timings:
            report['timing_seconds'] = {'dedup_read': round(checked - began, 3),
                                        'download_decode': round(downloaded - checked, 3),
                                        'inference': round(inferred - downloaded, 3),
                                        'enqueue_counts': round(time.monotonic() - inferred, 3)}
    return len(events)


def work(store, settings, detector, cache_dir="data/cache", batch_size=16, once=False,
         cache_max_bytes=512 * 1024**2, start_at=None, group_suffix=None, max_batches=None, download_workers=4,
         worker_id=None, captured_after=None):
    if group_suffix and not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', group_suffix):
        raise ValueError('INVALID_WORKER_GROUP_SUFFIX')
    if worker_id is not None and not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', worker_id):
        raise ValueError('INVALID_WORKER_ID')
    if not 1 <= batch_size <= 256 or cache_max_bytes < 5 * 1024**2 or (max_batches is not None and max_batches < 1):
        raise ValueError('INVALID_WORKER_BATCH_OR_CACHE_LIMIT')
    if not 1 <= download_workers <= 16 or cache_max_bytes < batch_size * 5 * 1024**2:
        raise ValueError('WORKER_CACHE_MUST_FIT_PINNED_BATCH')
    epoch_ms = int(utc(start_at).timestamp() * 1000) if start_at is not None else None
    captured_after = utc(captured_after) if captured_after is not None else None
    consumer_config = {
        "bootstrap.servers": settings.kafka_servers,
        "group.id": f"yolo-{settings.lane}-{detector.detector_id}" + ('-' + group_suffix if group_suffix else ''),
        "enable.auto.commit": False, "auto.offset.reset": "earliest", "max.poll.interval.ms": 900000,
    }
    if worker_id:
        consumer_config['client.id'] = worker_id
    consumer = Consumer(consumer_config)
    def assigned(client, partitions):
        committed = client.committed(partitions, timeout=10)
        if len(committed) != len(partitions) or any(part.error for part in committed):
            raise RuntimeError('WORKER_COMMITTED_OFFSETS_UNAVAILABLE')
        missing = [part for part, prior in zip(partitions, committed) if prior.offset < 0]
        offsets = client.offsets_for_times([
            type(part)(part.topic, part.partition, epoch_ms) for part in missing], timeout=10) if missing else []
        if len(offsets) != len(missing) or any(part.error for part in offsets):
            raise RuntimeError('WORKER_TIMESTAMP_OFFSETS_UNAVAILABLE')
        positions = {(part.topic, part.partition): part.offset for part in offsets}
        for part, prior in zip(partitions, committed):
            part.offset = prior.offset if prior.offset >= 0 else positions[(part.topic, part.partition)]
        client.assign(partitions)

    if start_at is not None:
        consumer.subscribe([settings.topic('images')], on_assign=assigned)
    else:
        consumer.subscribe([settings.topic('images')])
    cache = SourceCache(cache_dir, max_bytes=cache_max_bytes)
    stop = threading.Event()
    previous = {}
    if threading.current_thread() is threading.main_thread():
        previous = {sig: signal.signal(sig, lambda *_: stop.set()) for sig in (signal.SIGTERM, signal.SIGINT)}
    try:
        with cache_lease(cache_dir):
            return _consume(consumer, store, settings, detector, cache, batch_size, once, max_batches, stop,
                            download_workers, captured_after, progress_worker_id=worker_id)
    finally:
        consumer.close()
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def _consume(consumer, store, settings, detector, cache, batch_size, once, max_batches, stop, download_workers,
             captured_after=None, progress_worker_id=None):
    batches = 0
    last_wait_report = 0
    batch_info = {}
    def progress(phase):
        print(json.dumps({'stage': 'worker_progress', 'worker_id': progress_worker_id,
                          'phase': phase, 'at': time.time(), 'batch': batches + 1, **batch_info}), flush=True)
    while not stop.is_set():
        if progress_worker_id and time.monotonic() - last_wait_report >= 30:
            batch_info = {}
            progress('consume')
            last_wait_report = time.monotonic()
        polled = time.monotonic()
        messages = consumer.consume(num_messages=batch_size, timeout=2)
        consume_seconds = time.monotonic() - polled
        if not messages:
            if once:
                return 0
            continue
        events = []
        for message in messages:
            if message.error():
                raise RuntimeError(str(message.error()))
            try:
                events.append(ImageEvent.model_validate_json(message.value()))
            except ValueError as error:
                payload = {"raw": message.value().decode(errors="replace")[:4096]}
                with store.connect() as conn:
                    store.dead_letter(conn, settings.lane, "images", payload, error)
        if getattr(detector, 'node_ids', None) is not None:
            selected = []
            for event in events:
                if event.camera_id in detector.node_ids:
                    selected.append(event)
                else:
                    with store.connect() as conn:
                        store.dead_letter(conn, settings.lane, 'image-cohort', event.model_dump(mode='json'),
                                          'IMAGE_OUTSIDE_WORKER_COHORT')
            events = selected
        filtered_before_start = 0
        if captured_after is not None:
            fresh = [event for event in events if event.captured_at >= captured_after]
            filtered_before_start = len(events) - len(fresh)
            events = fresh
        began = time.monotonic()
        report = {}
        if events:
            batch_info = {'selected_events': len(events), 'oldest_capture': min(e.captured_at for e in events).isoformat(),
                          'newest_capture': max(e.captured_at for e in events).isoformat()}
        else:
            batch_info = {'selected_events': 0}
        batch_info['polled_messages'] = len(messages)
        options = {'on_progress': progress} if progress_worker_id else {}
        n = process_images(store, settings, detector, events, cache, report=report,
                           download_workers=download_workers, measure_timings=True, **options)
        committing = time.monotonic()
        if progress_worker_id:
            progress('kafka_commit')
        consumer.commit(asynchronous=False)
        commit_seconds = time.monotonic() - committing
        batches += 1
        print(json.dumps({"stage": "yolo", "images": n, "detector_id": detector.detector_id,
                          **report, 'filtered_before_start': filtered_before_start,
                          'consume_seconds': round(consume_seconds, 3),
                          'commit_seconds': round(commit_seconds, 3),
                          **batch_info,
                          'seconds': round(time.monotonic() - began, 3)}), flush=True)
        last_wait_report = 0
        if once or (max_batches is not None and batches >= max_batches):
            return n
