import json
from pathlib import Path
from types import SimpleNamespace

from confluent_kafka import Consumer

from .contracts import CLASSES, CountEvent, ImageEvent, digest
from .roi import ROI
from .sources import SourceCache, sha256_file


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
    def __init__(self, path):
        import torch
        from ultralytics import YOLO
        config_path = Path(path).resolve()
        config = json.loads(config_path.read_text())
        required = {"weights", "weights_sha256", "roi", "roi_sha256", "model_class_names",
                    "model_class_to_output", "confidence_per_class", "imgsz", "nms_iou", "max_det", "rect"}
        if set(config) != required:
            raise ValueError("detector config must explicitly supply the complete counting policy")
        weights, roi = [(config_path.parent / config[k]).resolve() for k in ("weights", "roi")]
        for key, artifact in (("weights", weights), ("roi", roi)):
            if sha256_file(artifact) != config[key + "_sha256"]:
                raise ValueError("DETECTOR_ARTIFACT_CHECKSUM_MISMATCH")
        if not torch.cuda.is_available():
            raise ValueError("YOLO_REQUIRES_GPU: use GPU server; fixture mode is explicit")
        self.config = SimpleNamespace(**config)
        self.roi = ROI(json.loads(roi.read_text()))
        self.model = YOLO(str(weights), task="detect")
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
        self.detector_id = digest({
            "config": {k: v for k, v in config.items() if k not in ("weights", "roi")},
            "torch": torch.__version__, "ultralytics": ultralytics.__version__,
            "precision": "fp32", "class_order": CLASSES,
            "worker_code": sha256_file(Path(__file__)),
            "roi_code": sha256_file(Path(__file__).with_name("roi.py")),
        })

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


def process_images(store, settings, detector, events, cache):
    decoded, valid, results = [], [], {}
    for event in events:
        try:
            image = cache.image(event)
            if isinstance(detector, YoloDetector):
                detector.roi.check_size(event.camera_id, *image.size)
            decoded.append(image)
            valid.append(event)
        except (ValueError, FileNotFoundError) as error:
            results[event.image_id] = error
    if valid:
        if isinstance(detector, FixtureDetector):
            values = [[2, 0, 1, 0] if image.getpixel((0, 0))[0] > 100 else [0, 0, 0, 0]
                      for image in decoded]
        else:
            # GPU/network failures abort the batch; raw offsets remain uncommitted for retry.
            values = detector.predict_images(valid, decoded)
        results.update({event.image_id: value for event, value in zip(valid, values)})
    with store.connect() as conn:
        for event in events:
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
            store.enqueue(conn, settings.lane, "count:" + count.event_id, settings.topic("counts"),
                          event.camera_id, count.model_dump(mode="json"))
    return len(events)


def work(store, settings, detector, cache_dir="data/cache", batch_size=16, once=False):
    consumer = Consumer({
        "bootstrap.servers": settings.kafka_servers,
        "group.id": f"yolo-{settings.lane}-{detector.detector_id}",
        "enable.auto.commit": False, "auto.offset.reset": "earliest", "max.poll.interval.ms": 900000,
    })
    consumer.subscribe([settings.topic("images")])
    cache = SourceCache(cache_dir)
    try:
        while True:
            messages = consumer.consume(num_messages=batch_size, timeout=2)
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
            n = process_images(store, settings, detector, events, cache)
            consumer.commit(asynchronous=False)
            print(json.dumps({"stage": "yolo", "images": n, "detector_id": detector.detector_id}), flush=True)
            if once:
                return n
    finally:
        consumer.close()
