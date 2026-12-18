"""Host-side cold operational snapshot. Uses stdlib and Docker; restores prior service states."""

import json
import os
import select
import shutil
import stat
import subprocess
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from .backup_bundle import save_json, sha256


def run(command, **kwargs):
    return subprocess.check_output(command, text=True, stderr=subprocess.DEVNULL, **kwargs).strip()


def active(unit):
    return subprocess.run(['systemctl', 'is-active', '--quiet', unit],
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0


def kafka_offsets(identifier, image):
    # A second JVM inside the broker's cgroup can OOM the CLI/broker under a budget profile.
    name = 'traffic-backup-offsets-' + uuid.uuid4().hex
    try:
        return run(['docker', 'run', '--rm', '--pull=never', '--name', name,
                    '--memory', '384m', '--cpus', '0.5', '--network', 'container:' + identifier,
                    '-e', 'KAFKA_HEAP_OPTS=-Xms32m -Xmx96m',
                    '--entrypoint', '/opt/kafka/bin/kafka-get-offsets.sh', image,
                    '--bootstrap-server', 'localhost:9092', '--topic', 'traffic\\..*', '--time', '-1'],
                   timeout=90)
    finally:
        subprocess.run(['docker', 'rm', '-f', name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def copy_source(source, destination, allowed, reserve_bytes=512 * 1024**2, ancestors=()):
    source, destination, allowed = Path(source), Path(destination), Path(allowed).resolve()
    resolved = source.resolve(strict=True)
    if resolved != allowed and allowed not in resolved.parents:
        raise ValueError('BACKUP_SOURCE_ESCAPES_ALLOWED_ROOT')
    if resolved.is_dir():
        if resolved in ancestors:
            raise ValueError('BACKUP_SOURCE_SYMLINK_LOOP')
        destination.mkdir(parents=True, exist_ok=True, mode=0o700)
        for item in sorted(resolved.iterdir()):
            if item.name not in ('__pycache__', '.git') and item.suffix != '.pyc':
                copy_source(item, destination / item.name, allowed, reserve_bytes, (*ancestors, resolved))
    elif stat.S_ISREG(resolved.stat().st_mode):
        destination.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        if shutil.disk_usage(destination.parent).free < reserve_bytes + resolved.stat().st_size:
            raise ValueError('BACKUP_DISK_RESERVE_REQUIRED')
        shutil.copy2(resolved, destination)
    else:
        raise ValueError('BACKUP_REJECTS_SPECIAL_FILES')


class DockerCapture:
    def __init__(self, config):
        self.config = config
        self.root = Path(config['project_root']).resolve()

    def containers(self):
        ids = []
        for project in self.config['projects']:
            ids += run(['docker', 'ps', '-aq', '--filter', 'label=com.docker.compose.project=' + project]).splitlines()
        if not ids:
            raise ValueError('BACKUP_COMPOSE_PROJECT_NOT_FOUND')
        return json.loads(run(['docker', 'inspect', *ids]))

    @contextmanager
    def quiesce(self):
        containers = self.containers()
        postgres = next(c for c in containers if c['Config']['Labels'].get('com.docker.compose.service') == 'postgres')
        api = next(c for c in containers if c['Config']['Labels'].get('com.docker.compose.service') == 'api')
        if postgres['State']['Status'] != 'running':
            raise ValueError('BACKUP_POSTGRES_MUST_BE_RUNNING')
        timers = [unit for unit in self.config['timer_units'] if active(unit)]
        units = [unit for unit in self.config['writer_units'] if active(unit)]
        kafka, writers = [], []
        attempted_writers, attempted_kafka = False, False
        self.kafka_offsets = []
        stopped_units, stopped_timers = [], []
        try:
            for unit in timers:
                subprocess.run(['systemctl', 'stop', unit], check=True)
                stopped_timers.append(unit)
            deadline = time.monotonic() + 300
            while any(active(unit) for unit in self.config['wait_units']):
                if time.monotonic() > deadline:
                    raise RuntimeError('BACKUP_EXISTING_JOB_DID_NOT_FINISH')
                time.sleep(2)
            for unit in units:
                subprocess.run(['systemctl', 'stop', unit], check=True)
                stopped_units.append(unit)
            # One-off compose lake containers can disappear while waiting for the
            # lake unit. Refresh before stopping anything; do not resume stale IDs.
            containers = self.containers()
            postgres = next(c for c in containers
                            if c['Config']['Labels'].get('com.docker.compose.service') == 'postgres')
            api = next(c for c in containers if c['Config']['Labels'].get('com.docker.compose.service') == 'api')
            if postgres['State']['Status'] != 'running':
                raise ValueError('BACKUP_POSTGRES_MUST_BE_RUNNING')
            running = [c for c in containers if c['State']['Status'] == 'running' and c['Id'] != postgres['Id']]
            kafka = [c['Id'] for c in running if c['Config']['Labels'].get('com.docker.compose.service') == 'kafka']
            writers = [c['Id'] for c in running if c['Id'] not in kafka]
            if writers:
                attempted_writers = True
                run(['docker', 'stop', '--time', '30', *writers])
            if kafka:
                for identifier in kafka:
                    image = next(c for c in running if c['Id'] == identifier).get('Image', 'apache/kafka:3.9.0')
                    offsets = kafka_offsets(identifier, image)
                    self.kafka_offsets.extend(offsets.splitlines())
                attempted_kafka = True
                run(['docker', 'stop', '--time', '30', *kafka])
            yield containers, postgres, api
        finally:
            failures = []
            if attempted_kafka:
                try:
                    run(['docker', 'start', *kafka])
                except Exception:
                    failures.append('kafka')
            if attempted_writers:
                try:
                    run(['docker', 'start', *writers])
                except Exception:
                    failures.append('writers')
            for unit in stopped_units + stopped_timers:
                try:
                    subprocess.run(['systemctl', 'start', unit], check=True)
                except Exception:
                    failures.append('unit')
            if failures:
                raise RuntimeError('BACKUP_FAILED_TO_RESUME_ALL_SERVICES')

    @contextmanager
    def fence(self, api):
        # Docker env is consumed in memory and never included in public receipts/logs.
        environment = {**os.environ}
        entry = next(s for s in api['Config']['Env'] if s.startswith('DATABASE_URL='))
        environment['DATABASE_URL'] = entry.split('=', 1)[1]
        command = ['docker', 'run', '--rm', '-i', '--network', self.config['docker_network'],
                   '--env', 'DATABASE_URL', '--entrypoint', 'python', self.config['backup_image'],
                   '-m', 'traffic_platform.backup_state']
        process = subprocess.Popen(command, env=environment, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                   stderr=subprocess.DEVNULL, text=True)
        try:
            if not select.select([process.stdout], [], [], 180)[0]:
                raise RuntimeError('BACKUP_WRITE_FENCE_TIMEOUT')
            line = process.stdout.readline()
            if not line:
                raise RuntimeError('BACKUP_WRITE_FENCE_FAILED')
            state = json.loads(line)
            yield state
            if process.poll() is not None:
                raise RuntimeError('BACKUP_WRITE_FENCE_LOST')
        finally:
            if process.poll() is None:
                process.stdin.write('\n')
                process.stdin.flush()
                process.stdin.close()
            try:
                process.wait(timeout=30)
            except subprocess.TimeoutExpired:
                process.terminate()
                process.wait(timeout=30)

    def capture(self, directory):
        directory = Path(directory)
        directory.mkdir(parents=True, exist_ok=False, mode=0o700)
        if shutil.disk_usage(directory).free < self.config['min_free_bytes']:
            raise ValueError('BACKUP_DISK_RESERVE_REQUIRED')
        started = datetime.now(timezone.utc).isoformat()
        with self.quiesce() as (containers, postgres, api), self.fence(api) as snapshot:
            print(json.dumps({'backup_stage': 'writers_paused_database_fenced'}), flush=True)
            postgres_name = postgres['Name'].lstrip('/')
            database = directory / 'postgres'
            database.mkdir(mode=0o700)
            for arguments, name in [(['pg_dump', '-U', 'traffic', '-d', 'traffic_platform', '-Fc', '-Z', '6',
                                      '--lock-wait-timeout=30s'], 'database.dump'),
                                     (['pg_dumpall', '-U', 'traffic', '--globals-only'], 'globals.sql')]:
                with open(database / name, 'xb') as output:
                    process = subprocess.Popen(['docker', 'exec', postgres_name, *arguments], stdout=output,
                                               stderr=subprocess.DEVNULL)
                    while process.poll() is None:
                        if shutil.disk_usage(directory).free < 512 * 1024**2:
                            process.terminate()
                            process.wait()
                            raise ValueError('BACKUP_DISK_RESERVE_REQUIRED')
                        time.sleep(1)
                    if process.returncode != 0:
                        raise RuntimeError('BACKUP_POSTGRES_DUMP_FAILED')
            print(json.dumps({'backup_stage': 'postgres_dump_complete',
                              'bytes': (database / 'database.dump').stat().st_size}), flush=True)
            with open(database / 'database.dump', 'rb') as source:
                subprocess.run(['docker', 'exec', '-i', postgres_name, 'pg_restore', '--list'],
                               stdin=source, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)
            for relative in self.config['project_paths']:
                path = self.root / relative
                if path.exists():
                    copy_source(path, directory / 'project' / relative, self.root)
            for relative in self.config['required_project_paths']:
                if not (directory / 'project' / relative).exists():
                    raise ValueError('BACKUP_REQUIRED_PROJECT_PATH_MISSING')
            for container in containers:
                service = container['Config']['Labels'].get('com.docker.compose.service')
                if service == 'api':
                    volume = next(Path(m['Source']) for m in container['Mounts'] if m['Destination'] == '/data')
                    paths = ['checkpoints', 'lake/_managed/latest-catalog.json']
                    for manifest in snapshot['pending_manifests']:
                        for item in manifest.get('add', []):
                            paths.append('lake/_managed/staging/' + item['sha256'] + '.' + item['metadata']['format'])
                    for path in snapshot['local_inputs']:
                        if path.startswith('/data/'):
                            paths.append(path[len('/data/'):])
                    for path in set(paths):
                        if (volume / path).exists():
                            copy_source(volume / path, directory / 'platform-data' / path, volume)
                if service == 'kafka':
                    volume = next(Path(m['Source']) for m in container['Mounts'] if m['Destination'] == '/var/lib/kafka/data')
                    copy_source(volume, directory / 'kafka-data', volume)
                if service in ('collector', 'crawler'):
                    for mount in container['Mounts']:
                        if mount['Destination'] == '/data':
                            volume = Path(mount['Source'])
                            if (volume / 'spool').exists():
                                copy_source(volume / 'spool', directory / 'crawler-spool', volume)
            for path in self.config['extra_paths']:
                path = Path(path)
                if path.exists():
                    copy_source(path, directory / 'extra' / path.name, path)
            snapshot.update({'started_at': started, 'captured_at': datetime.now(timezone.utc).isoformat(),
                             'postgres_major': 17, 'database_dump_sha256': sha256(database / 'database.dump'),
                             'containers': [{'name': c['Name'], 'image_id': c['Image'],
                                             'was_running': c['State']['Status'] == 'running'} for c in containers],
                             'kafka_data_included': (directory / 'kafka-data').exists(),
                             'kafka_end_offsets': sorted(self.kafka_offsets),
                             'scope': 'cold operational snapshot; remote lake objects remain in HF'})
            save_json(directory / 'snapshot.json', snapshot)
        return snapshot
