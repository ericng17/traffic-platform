"""Bounded transport prefetch for an existing, unchanged bucket-inference policy.

The original GPU batch, FP32 detector, exact-Xet reads and transactional result
writer remain in charge. This driver records its own execution fingerprint.
"""
import argparse
import hashlib
import json
import logging
import sqlite3
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

from traffic_platform import bucket_inference as base

ORIGINAL_READER = base.BucketReader
ORIGINAL_PROCESS = base.process_batch
READERS = []
TRANSPORT_BATCH = 128
LOG = logging.getLogger(__name__)
API_PACER = None


class ApiPacer:
    """Reserve anonymous Hub API quota for Xet token refreshes outside httpx."""
    def __init__(self, interval=1.2, clock=time.monotonic, sleep=time.sleep):
        self.interval, self.clock, self.sleep = interval, clock, sleep
        self.next_request = 0.0
        self.requests = 0
        self.wait_seconds = 0.0
        self.lock = threading.Lock()

    def __call__(self, request):
        if request.url.host != 'huggingface.co' or not request.url.path.startswith('/api/buckets/'):
            return
        with self.lock:
            delay = max(0.0, self.next_request-self.clock())
            if delay:
                self.sleep(delay)
            self.wait_seconds += delay
            self.requests += 1
            self.next_request = self.clock()+self.interval


def install_api_pacing():
    global API_PACER
    from huggingface_hub import set_client_factory
    from huggingface_hub.utils._http import default_client_factory
    API_PACER = ApiPacer()
    def factory():
        client = default_client_factory()
        client.event_hooks.setdefault('request', []).append(API_PACER)
        return client
    set_client_factory(factory)


class PrefetchReader:
    def __init__(self, job, directory, api):
        self.job = job
        self.directory = Path(directory)
        config = dict(job, batch_size=TRANSPORT_BATCH)
        self.demand = ORIGINAL_READER(config, self.directory/'demand', api)
        self.ahead = ORIGINAL_READER(config, self.directory/'ahead', type(api)())
        self.db = sqlite3.connect('file:'+str(self.directory.parent/'checkpoint.sqlite')+'?mode=ro',
                                  uri=True, timeout=15)
        self.db.row_factory = sqlite3.Row
        self.pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix='traffic-download')
        self.future = None
        self.future_ids = set()
        self.ready = {}
        self.closed = False
        self.started = time.monotonic()
        self.last_report = self.started
        self.completed = 0
        self.infer_seconds = 0.0
        self.counters = {'download_calls': 0, 'download_images': 0, 'download_seconds': 0.0,
                         'wait_seconds': 0.0, 'prefetch_hits': 0, 'prefetch_failures': 0,
                         'rate_limit_retries': 0}
        self.mutex = threading.Lock()
        READERS.append(self)

    def _download(self, reader, rows):
        start = time.monotonic()
        try:
            for attempt in range(3):
                try:
                    return reader.read(rows)
                except Exception as error:
                    if attempt == 2 or not any(token in str(error) for token in ('429', 'Rate limited')):
                        raise
                    with self.mutex:
                        self.counters['rate_limit_retries'] += 1
                    time.sleep(5 * 2**attempt)
        finally:
            with self.mutex:
                self.counters['download_calls'] += 1
                self.counters['download_images'] += len(rows)
                self.counters['download_seconds'] += time.monotonic()-start

    def _collect(self):
        future = self.future
        self.future = None
        self.future_ids = set()
        try:
            for value in future.result():
                self.ready[value[0]['image_id']] = value
        except Exception as error:
            # Speculative transfer failures do not turn another batch into errors.
            # The original process_batch handles retries for actual demanded rows.
            with self.mutex:
                self.counters['prefetch_failures'] += 1
            LOG.warning('Speculative download failed; demand retry remains active: %s', type(error).__name__)

    def _schedule(self, exclude):
        if self.future is not None or len(self.ready) > TRANSPORT_BATCH//2:
            return
        selected = []
        for row in self.db.execute(
            "SELECT * FROM images WHERE status='pending' AND retry_at<=? "
            'ORDER BY captured_at,image_id LIMIT ?', (time.time(), TRANSPORT_BATCH*2+self.job['batch_size'])
        ):
            if row['image_id'] in self.ready or row['image_id'] in exclude:
                continue
            selected.append(dict(row))
            if len(selected) == TRANSPORT_BATCH:
                break
        if selected:
            self.future_ids = {row['image_id'] for row in selected}
            self.future = self.pool.submit(self._download, self.ahead, selected)

    def read(self, rows):
        start = time.monotonic()
        ids = {row['image_id'] for row in rows}
        if self.future is not None and (self.future.done() or bool(ids & self.future_ids)):
            self._collect()
        missing = [row for row in rows if row['image_id'] not in self.ready]
        hits = len(rows)-len(missing)
        if missing:
            for value in self._download(self.demand, missing):
                self.ready[value[0]['image_id']] = value
        decoded = [self.ready.pop(row['image_id']) for row in rows]
        self._schedule(ids)
        with self.mutex:
            self.counters['prefetch_hits'] += hits
            self.counters['wait_seconds'] += time.monotonic()-start
        return decoded

    def report(self, processed):
        self.completed += processed
        now = time.monotonic()
        if now-self.last_report < 30:
            return
        with self.mutex:
            counters = dict(self.counters)
        record = {'observed_at': datetime.now(timezone.utc).isoformat(),
                  'execution_driver': 'bounded-transport-prefetch-v2-api-paced',
                  'transport_batch': TRANSPORT_BATCH, 'gpu_batch': self.job['batch_size'],
                  'precision': 'fp32', 'elapsed_seconds': now-self.started,
                  'processed_images': self.completed,
                  'images_per_second_since_start': self.completed/(now-self.started),
                  'inference_seconds': self.infer_seconds, 'ready_images': len(self.ready),
                  'inflight_images': len(self.future_ids), **counters}
        if API_PACER is not None:
            record['hub_api_requests'] = API_PACER.requests
            record['hub_api_pacing_seconds'] = API_PACER.wait_seconds
        base.write_json(self.directory.parent/'performance.json', record)
        self.last_report = now

    def close(self):
        if self.closed:
            return
        self.closed = True
        self.pool.shutdown(wait=True, cancel_futures=True)
        self.db.close()
        self.ready.clear()


def process_batch(job, ledger, reader, detector, batch_size):
    if not getattr(detector, '_transport_timing_installed', False):
        original_predict = detector.predict_images
        def timed_predict(events, images):
            start = time.monotonic()
            try:
                return original_predict(events, images)
            finally:
                reader.infer_seconds += time.monotonic()-start
        detector.predict_images = timed_predict
        detector._transport_timing_installed = True
    processed = ORIGINAL_PROCESS(job, ledger, reader, detector, batch_size)
    reader.report(processed)
    return processed


def main():
    global TRANSPORT_BATCH
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument('--transport-batch', type=int, choices=[32, 64, 128], default=128)
    options, passthrough = parser.parse_known_args()
    TRANSPORT_BATCH = options.transport_batch
    # Keep the immutable original job identity; scheduling provenance is separate
    # from detector semantics and is explicitly persisted beside the checkpoint.
    job_parser = argparse.ArgumentParser(add_help=False)
    job_parser.add_argument('--workdir', type=Path, required=True)
    job_parser.add_argument('--config', default='config/inference-138.json')
    job_parser.add_argument('--shard-index', type=int, required=True)
    settings, _ = job_parser.parse_known_args(passthrough)
    job, _, _, _, identity = base.load_job(settings.config)
    if job['batch_size'] != 16:
        raise ValueError('THIS_ROLLOUT_REQUIRES_ORIGINAL_GPU_BATCH_16')
    folder = settings.workdir/f'shard-{settings.shard_index:02d}'
    record = {'schema_version': 1, 'started_at': datetime.now(timezone.utc).isoformat(),
              'driver_sha256': hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
              'original_runner_sha256': hashlib.sha256(Path(base.__file__).read_bytes()).hexdigest(),
              'original_job_id': identity, 'transport_batch': TRANSPORT_BATCH,
              'hub_api_min_interval_seconds': 1.2,
              'gpu_batch': 16, 'precision': 'fp32', 'semantic_change': False,
              'compatibility': 'Original exact-Xet reader, detector, retry/commit/export policy; bounded speculative downloads only.'}
    base.write_json(folder/'execution-driver.json', record)
    install_api_pacing()
    base.BucketReader = PrefetchReader
    base.process_batch = process_batch
    sys.argv = [sys.argv[0], *passthrough]
    try:
        base.main()
    finally:
        for reader in READERS:
            reader.close()


if __name__ == '__main__':
    main()
