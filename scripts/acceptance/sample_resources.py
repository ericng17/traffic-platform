"""Companion sampler for the VPS or GPU host; keeps remote-host data separate."""

import argparse
import math
import signal
import threading
import time
from pathlib import Path

from traffic_platform.acceptance import write_json
from traffic_platform.acceptance_metrics import CsvLog, HostSampler, RESOURCE_COLUMNS, timestamp


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--duration-seconds', type=float, default=7200)
    parser.add_argument('--interval-seconds', type=float, default=5)
    parser.add_argument('--container', action='append', default=[])
    args = parser.parse_args()
    if not all(math.isfinite(value) and value > 0 for value in (args.duration_seconds, args.interval_seconds)):
        parser.error('duration and interval must be finite and positive')
    args.output.mkdir(parents=True, exist_ok=False)
    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    sampler = HostSampler(args.output, args.container)
    log = CsvLog(args.output / 'resources.csv', RESOURCE_COLUMNS)
    write_json(args.output / 'resource_manifest.json',
               {'run_id': args.run_id, 'started_at': timestamp(), 'containers': args.container,
                'scope': 'this host only; join main run by run_id and UTC sample time'})
    deadline = time.monotonic() + args.duration_seconds
    try:
        while not stop.is_set():
            log.append(sampler.sample())
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            stop.wait(min(args.interval_seconds, remaining))
    finally:
        log.close()


if __name__ == '__main__':
    main()
