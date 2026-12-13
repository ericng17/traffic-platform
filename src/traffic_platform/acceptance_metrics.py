"""Bounded local-host sampling; unknown measurements stay null."""

import csv
import json
import math
import shutil
import socket
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np


def timestamp():
    return datetime.now(timezone.utc).isoformat()


def distribution(values, missing=0):
    values = [float(v) for v in values if v is not None and math.isfinite(float(v))]
    return {'samples': len(values), 'missing': missing, 'negative_samples': sum(v < 0 for v in values),
            **{name: float(np.percentile(values, p)) if values else None
               for name, p in [('p50', 50), ('p95', 95), ('p99', 99)]},
            'maximum': max(values) if values else None}


class CsvLog:
    def __init__(self, path, columns):
        self.stream = Path(path).open('x', newline='')
        self.writer = csv.DictWriter(self.stream, columns)
        self.writer.writeheader()
        self.stream.flush()

    def append(self, row):
        self.writer.writerow({k: json.dumps(v) if isinstance(v, (list, dict)) else v for k, v in row.items()})
        self.stream.flush()

    def close(self):
        self.stream.close()


RESOURCE_COLUMNS = ['sampled_at', 'host', 'cpu_percent', 'memory_total_bytes', 'memory_available_bytes',
                    'harness_rss_bytes', 'disk_total_bytes', 'disk_free_bytes', 'network_rx_bytes',
                    'network_tx_bytes', 'network_rx_bytes_per_second', 'network_tx_bytes_per_second',
                    'gpus', 'gpu_status', 'containers', 'container_status', 'errors']


class HostSampler:
    def __init__(self, output, containers=()):
        self.output, self.containers, self.previous = Path(output), containers, None

    def sample(self):
        row = dict.fromkeys(RESOURCE_COLUMNS)
        row.update(sampled_at=timestamp(), host=socket.gethostname(), errors=[])
        try:
            cpu = list(map(int, Path('/proc/stat').read_text().splitlines()[0].split()[1:9]))
            memory = dict((key.rstrip(':'), int(value) * 1024)
                          for key, value, *_ in (line.split() for line in Path('/proc/meminfo').read_text().splitlines()))
            rss = next(int(line.split()[1]) * 1024 for line in Path('/proc/self/status').read_text().splitlines()
                       if line.startswith('VmRSS:'))
            network = [line.split(':', 1)[1].split() for line in Path('/proc/net/dev').read_text().splitlines()[2:]
                       if not line.lstrip().startswith('lo:')]
            rx, tx = sum(int(r[0]) for r in network), sum(int(r[8]) for r in network)
            now, total, idle = time.monotonic(), sum(cpu), cpu[3] + cpu[4]
            row.update(memory_total_bytes=memory['MemTotal'], memory_available_bytes=memory['MemAvailable'],
                       harness_rss_bytes=rss, network_rx_bytes=rx, network_tx_bytes=tx)
            if self.previous:
                old_time, old_total, old_idle, old_rx, old_tx = self.previous
                elapsed = now - old_time
                if total > old_total:
                    row['cpu_percent'] = 100 * (1 - (idle - old_idle) / (total - old_total))
                if elapsed > 0 and rx >= old_rx and tx >= old_tx:
                    row.update(network_rx_bytes_per_second=(rx - old_rx) / elapsed,
                               network_tx_bytes_per_second=(tx - old_tx) / elapsed)
            self.previous = now, total, idle, rx, tx
        except (OSError, ValueError, StopIteration, KeyError) as error:
            row['errors'].append('HOST_' + type(error).__name__)
        disk = shutil.disk_usage(self.output)
        row.update(disk_total_bytes=disk.total, disk_free_bytes=disk.free)
        row['gpus'], row['gpu_status'] = self.gpus()
        row['containers'], row['container_status'] = self.docker()
        return row

    @staticmethod
    def gpus():
        if not shutil.which('nvidia-smi'):
            return [], 'NOT_AVAILABLE'
        try:
            result = subprocess.run(['nvidia-smi', '--query-gpu=uuid,name,utilization.gpu,memory.used,memory.total',
                                     '--format=csv,noheader,nounits'], capture_output=True, text=True,
                                    timeout=5, check=True)
            return [dict(zip(['uuid', 'name', 'utilization_percent', 'memory_used_mib', 'memory_total_mib'], row))
                    for row in csv.reader(result.stdout.splitlines(), skipinitialspace=True)], 'MEASURED'
        except (OSError, subprocess.SubprocessError):
            return [], 'ERROR'

    def docker(self):
        if not self.containers:
            return [], 'NOT_REQUESTED'
        try:
            result = subprocess.run(['docker', 'stats', '--no-stream', '--format', '{{json .}}', *self.containers],
                                    capture_output=True, text=True, timeout=8, check=True)
            return [json.loads(line) for line in result.stdout.splitlines()], 'MEASURED'
        except (OSError, ValueError, subprocess.SubprocessError):
            return [], 'ERROR'


class KafkaLag:
    """Topic/group-wide diagnostic, not a per-run count. Never join a consumer group."""
    def __init__(self, settings, groups):
        from confluent_kafka import Consumer
        self.topic = settings.topic('counts')
        self.clients = {group: Consumer({'bootstrap.servers': settings.kafka_servers, 'group.id': group,
                                        'enable.auto.commit': False, 'socket.timeout.ms': 2000}) for group in groups}

    def sample(self):
        from confluent_kafka import TopicPartition
        rows = []
        for group, client in self.clients.items():
            try:
                deadline = time.monotonic() + 5

                def timeout():
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError('KAFKA_SAMPLE_DEADLINE')
                    return min(2, remaining)

                topic = client.list_topics(self.topic, timeout=timeout()).topics[self.topic]
                if topic.error:
                    raise RuntimeError('TOPIC_METADATA_ERROR')
                committed = client.committed([TopicPartition(self.topic, p) for p in topic.partitions], timeout=timeout())
                lag = 0
                for part in committed:
                    if part.error or part.offset < 0:
                        raise RuntimeError('NO_COMMITTED_OFFSET')
                    low, high = client.get_watermark_offsets(part, timeout=timeout())
                    if not low <= part.offset <= high:
                        raise RuntimeError('COMMITTED_OFFSET_OUTSIDE_LOG')
                    lag += high - part.offset
                rows.append({'group': group, 'topic': self.topic, 'lag': lag, 'status': 'MEASURED'})
            except Exception as error:
                rows.append({'group': group, 'topic': self.topic, 'lag': None,
                             'status': 'UNAVAILABLE', 'error': type(error).__name__})
        return rows

    def close(self):
        for client in self.clients.values():
            client.close()


def summarize_samples(directory):
    directory = Path(directory)
    cpu, available, disk, rss, resource_errors, samples = [], [], [], [], 0, 0
    gpu_statuses, container_statuses = set(), set()
    with (directory / 'resources.csv').open() as stream:
        for row in csv.DictReader(stream):
            samples += 1
            for key, target in [('cpu_percent', cpu), ('memory_available_bytes', available), ('harness_rss_bytes', rss)]:
                if row[key]:
                    target.append(float(row[key]))
            if row['disk_total_bytes'] and row['disk_free_bytes']:
                disk.append(float(row['disk_free_bytes']) / float(row['disk_total_bytes']))
            resource_errors += bool(json.loads(row['errors']))
            gpu_statuses.add(row['gpu_status'])
            container_statuses.add(row['container_status'])
    resources = {'samples': samples, 'cpu_percent': distribution(cpu), 'harness_rss_bytes': distribution(rss),
                 'minimum_memory_available_bytes': min(available) if available else None,
                 'minimum_free_disk_ratio': min(disk) if disk else None, 'error_samples': resource_errors,
                 'gpu_statuses': sorted(gpu_statuses), 'container_statuses': sorted(container_statuses),
                 'scope': 'local /proc namespace and output filesystem; remote VPS requires companion sampler'}
    peaks, count, errors, kafka_statuses = {}, 0, 0, set()
    with (directory / 'backlog.csv').open() as stream:
        for row in csv.DictReader(stream):
            count += 1
            errors += bool(row['sample_error'])
            for key in ('pending_outbox', 'pending_raw', 'dirty_minutes', 'pending_lake_counts',
                        'oldest_pending_outbox_seconds'):
                if row[key]:
                    peaks[key] = max(peaks.get(key, 0), float(row[key]))
            groups = json.loads(row['kafka_groups'])
            kafka_statuses.update(group['status'] for group in groups)
    return resources, {'samples': count, 'peaks': peaks, 'sample_errors': errors,
                       'kafka_lag_statuses': sorted(kafka_statuses) or ['NOT_REQUESTED'],
                       'limits': 'Final zero alone does not establish steady-state capacity; retain CSV time series'}
