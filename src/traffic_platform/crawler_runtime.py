"""Standalone camera → durable local spool → verified HF Bucket → platform API."""

import argparse
import json
import logging
import os
import signal
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from .collector import error_code, fetch_camera, validate_jpeg
from .crawler_config import load_config
from .crawler_spool import Spool
from .crawler_transport import Ingress, retry_policy
from .crawler_upload import IsolatedUploader

LOG = logging.getLogger(__name__)


class Crawler:
    def __init__(self, spool, objects=None, ingress=None, fetcher=fetch_camera):
        self.spool, self.config, self.fetcher = spool, spool.config, fetcher
        self.objects, self.ingress = objects, ingress
        self.busy = set()
        self.busy_lock = threading.Lock()
        self.inflight = set()
        self.inflight_lock = threading.Lock()

    def capture_one(self, row):
        try:
            if time.time() >= row['slot'] + self.config['capture_interval_seconds']:
                self.spool.finish(row['image_id'], 'missed', 'CAPTURE_WINDOW_ELAPSED')
                return
            try:
                body, received = self.fetcher(self.config, row['camera_id'])
                validate_jpeg(body, self.config['max_image_bytes'])
            except Exception as error:
                self.spool.finish(row['image_id'], 'fetch_error', error_code(error))
                return
            self.spool.accept(row, body, received)
        finally:
            with self.busy_lock:
                self.busy.discard(row['camera_id'])

    def schedule(self, pool, now=None):
        rows = self.spool.plan(now)
        if rows:
            offset = rows[0]['slot'] // self.config['capture_interval_seconds'] % len(rows)
            rows = rows[offset:] + rows[:offset]
        futures = []
        for row in rows:
            with self.busy_lock:
                if row['camera_id'] in self.busy:
                    self.spool.finish(row['image_id'], 'missed', 'PREVIOUS_CAPTURE_BUSY')
                    continue
                self.busy.add(row['camera_id'])
            futures.append(pool.submit(self.capture_one, row))
        return futures

    def transfer_once(self, state, after_external=None):
        with self.inflight_lock:
            row = self.spool.pending(state, self.inflight)
            if row is None:
                return False
            self.inflight.add(row['image_id'])
        try:
            if state == 'captured':
                path = self.spool.path(row['image_id'])
                if not path.exists():
                    raise ValueError('MISSING_LOCAL_IMAGE')
                self.objects.put_verified(row['object_key'], path, row['sha256'])
            else:
                self.ingress.send(self.spool.event(row))
            if after_external:
                after_external()
            if state == 'captured':
                self.spool.uploaded(row['image_id'])
            else:
                self.spool.accepted(row['image_id'])
        except Exception as error:
            code, delay, permanent = retry_policy(error, row['attempts'], self.config)
            self.spool.failed(row, code, delay, permanent)
            LOG.warning('transfer state=%s image_id=%s error=%s retry_seconds=%.1f quarantined=%s',
                        state, row['image_id'], code, delay, permanent)
        finally:
            with self.inflight_lock:
                self.inflight.discard(row['image_id'])
        return True

    def run(self, once=False):
        stop = threading.Event()
        failures = []

        def worker(state):
            try:
                while not stop.is_set():
                    worked = self.transfer_batch() if state == 'captured' else self.transfer_once(state)
                    if not worked:
                        stop.wait(0.5)
            except BaseException:
                failures.append('CRAWLER_TRANSFER_THREAD_FAILED')
                stop.set()

        with self.spool.lease():
            self.spool.recover()
            previous = {sig: signal.signal(sig, lambda *_: stop.set()) for sig in (signal.SIGINT, signal.SIGTERM)}
            threads = []
            try:
                if not once:
                    for state, count in (('captured', self.config['upload_workers']), ('uploaded', 1)):
                        for _ in range(count):
                            thread = threading.Thread(target=worker, args=(state,), name='crawler-' + state)
                            thread.start()
                            threads.append(thread)
                with ThreadPoolExecutor(max_workers=self.config['workers'], thread_name_prefix='capture') as pool:
                    pending = []
                    next_tick, next_report = time.monotonic(), time.monotonic()
                    while not stop.is_set():
                        for future in list(pending):
                            if future.done():
                                future.result()
                                pending.remove(future)
                        tick = time.monotonic()
                        if tick >= next_tick:
                            pending.extend(self.schedule(pool))
                            interval = self.config['capture_interval_seconds']
                            next_tick += (int((tick - next_tick) // interval) + 1) * interval
                            if once:
                                for future in pending:
                                    future.result()
                                for state in ('captured', 'uploaded'):
                                    for _ in range(len(self.spool.nodes)):
                                        if not (self.transfer_batch() if state == 'captured'
                                                else self.transfer_once(state)):
                                            break
                                break
                        if tick >= next_report:
                            LOG.info('crawler_status %s', json.dumps(self.spool.report()))
                            self.spool.cleanup()
                            next_report = tick + 60
                        stop.wait(min(0.25, max(0, next_tick - time.monotonic())))
            finally:
                stop.set()
                for thread in threads:
                    thread.join()
                for sig, handler in previous.items():
                    signal.signal(sig, handler)
            if failures:
                raise RuntimeError(failures[0])

    def transfer_batch(self):
        with self.inflight_lock:
            rows = self.spool.pending_batch(self.inflight)
            if not rows:
                return False
            self.inflight.update(row['image_id'] for row in rows)
        started = time.monotonic()
        verified = 0
        try:
            items = [(row['object_key'], self.spool.path(row['image_id']), row['sha256']) for row in rows]
            try:
                results = self.objects.put_many_verified(items)
            except Exception as error:
                results = dict.fromkeys((row['object_key'] for row in rows), error)
            for row in rows:
                error = results.get(row['object_key'], RuntimeError('BATCH_VERIFICATION_RESULT_MISSING'))
                if error is None:
                    self.spool.uploaded(row['image_id'])
                    verified += 1
                else:
                    code, delay, permanent = retry_policy(error, row['attempts'], self.config)
                    self.spool.failed(row, code, delay, permanent)
                    LOG.warning('transfer state=captured image_id=%s error=%s retry_seconds=%.1f quarantined=%s',
                                row['image_id'], code, delay, permanent)
        finally:
            with self.inflight_lock:
                self.inflight.difference_update(row['image_id'] for row in rows)
        LOG.info('upload_batch images=%d verified=%d seconds=%.3f', len(rows), verified, time.monotonic() - started)
        return True


def arguments(parser):
    parser.add_argument('--config', default='config/crawler-28.json')
    parser.add_argument('--spool', default='data/crawler-28')
    parser.add_argument('--once', action='store_true')
    parser.add_argument('--status', action='store_true', help='Offline local status; no network')
    parser.add_argument('--export-manifest', help='Export verified image metadata as JSONL; no network')
    parser.add_argument('--retry-image', help='Release one quarantined image after repairing its cause; stop service first')


def command(args):
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    if sum(bool(getattr(args, flag)) for flag in ('once', 'status', 'export_manifest', 'retry_image')) > 1:
        raise ValueError('CHOOSE_ONE_CRAWLER_ACTION')
    config, nodes = load_config(args.config)
    spool = Spool(args.spool, config, nodes)
    try:
        if args.status:
            print(json.dumps(spool.report()))
            return
        if args.export_manifest:
            spool.export(args.export_manifest)
            return
        if args.retry_image:
            with spool.lease():
                spool.retry(args.retry_image)
            print(json.dumps({'image_id': args.retry_image, 'retry_scheduled': True}))
            return
        token = os.environ.get('CRAWLER_API_TOKEN')
        hf_token = os.environ.get('HF_TOKEN')
        if not token or not hf_token:
            raise ValueError('HF_TOKEN_AND_CRAWLER_API_TOKEN_REQUIRED')
        objects = IsolatedUploader(config['bucket_uri'], config['upload_batch_timeout_seconds'])
        crawler = Crawler(spool, objects, Ingress(config['api_url'], token, config['api_timeout_seconds']))
        crawler.run(args.once)
    finally:
        spool.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    arguments(parser)
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    command(parser.parse_args())
