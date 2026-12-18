"""Restore an extracted operational backup locally; resume Spark only in an isolated VPS container.

No production DB/broker writes, no GPU. Default is a plan. Run with --execute only on the
operator machine, using a verified extracted backup and an authenticated SSH control socket.
"""
import argparse
import base64
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import tarfile
import time
import uuid


def checksum(path):
    with open(path, 'rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def remote(source, socket, timeout=600):
    result = subprocess.run(['ssh', '-F', '/dev/null', '-p', '6418', '-o', 'ControlPath=' + socket,
        '-o', 'BatchMode=yes', 'root@103.238.234.214', 'python3 -'], input=source,
        text=True, capture_output=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError('ISOLATED_SPARK_REMOTE_FAILED: ' + result.stderr[-1200:])
    return result.stdout


def validate(source):
    source = Path(source).resolve()
    snapshot = json.loads((source / 'snapshot.json').read_text())
    manifest = json.loads((source / 'manifest.json').read_text())
    if snapshot['postgres_major'] != 17 or not snapshot['kafka_data_included']:
        raise ValueError('RESTORE_DRILL_REQUIRES_MATCHED_POSTGRES_KAFKA_CHECKPOINT_BACKUP')
    selected = [row for row in manifest['files'] if row['path'].startswith(
        ('postgres/', 'kafka-data/', 'platform-data/checkpoints/live/'))]
    for row in selected:
        path = source / row['path']
        if not path.resolve().is_relative_to(source) or path.is_symlink() or checksum(path) != row['sha256']:
            raise ValueError('RESTORE_DRILL_INPUT_CHECKSUM_MISMATCH')
    if checksum(source / 'postgres/database.dump') != snapshot['database_dump_sha256']:
        raise ValueError('RESTORE_DRILL_DATABASE_CHECKSUM_MISMATCH')
    return snapshot, manifest['backup_id']


def execute(source, work, socket):
    from traffic_platform.backup_verify import verify
    from traffic_platform.contracts import CountEvent, canonical, digest
    from traffic_platform.store import Store
    from confluent_kafka import Producer, Consumer

    snapshot, backup_id = validate(source)
    identifier = 'dr-' + uuid.uuid4().hex[:10]
    project, pg, broker = 'traffic-' + identifier, identifier + '-postgres', identifier + '-kafka'
    database = 'traffic_restore_test'
    work.mkdir(parents=True, mode=0o700)
    os.chmod(work, 0o700)
    compose = {'name': project, 'services': {
        'postgres': {'image': 'postgres:17.4-bookworm', 'container_name': pg,
            'environment': {'POSTGRES_USER': 'recovery_admin', 'POSTGRES_PASSWORD': 'isolated_restore_fixture'},
            'ports': ['127.0.0.1:57440:5432'], 'volumes': ['pg:/var/lib/postgresql/data'], 'mem_limit': '512m'},
        'kafka': {'image': 'apache/kafka:3.9.0', 'container_name': broker,
            'environment': {'KAFKA_NODE_ID': '1', 'KAFKA_PROCESS_ROLES': 'broker,controller',
                'KAFKA_LISTENERS': 'INTERNAL://:9092,EXTERNAL://:39092,CONTROLLER://:9093',
                'KAFKA_ADVERTISED_LISTENERS': 'INTERNAL://kafka:9092,EXTERNAL://127.0.0.1:39092',
                'KAFKA_LISTENER_SECURITY_PROTOCOL_MAP': 'INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT',
                'KAFKA_INTER_BROKER_LISTENER_NAME': 'INTERNAL', 'KAFKA_CONTROLLER_LISTENER_NAMES': 'CONTROLLER',
                'KAFKA_CONTROLLER_QUORUM_VOTERS': '1@kafka:9093', 'KAFKA_HEAP_OPTS': '-Xms128m -Xmx512m',
                'KAFKA_LOG_DIRS': '/var/lib/kafka/data', 'KAFKA_AUTO_CREATE_TOPICS_ENABLE': 'false',
                'CLUSTER_ID': 'MkU3OEVBNTcwNTJENDM2Qk'},
            'ports': ['127.0.0.1:39092:39092'], 'volumes': ['kafka:/var/lib/kafka/data'], 'mem_limit': '1g'}},
        'volumes': {'pg': {}, 'kafka': {}}}
    config = work / 'compose.json'
    config.write_text(json.dumps(compose))
    dc = ['docker', 'compose', '-f', str(config)]
    log = open(work / 'restore.log', 'w')
    def run(args, **kwargs):
        return subprocess.run(args, check=True, stdout=log, stderr=log, **kwargs)
    forwarded = False
    remote_dir = '/opt/traffic-platform-deploy/lake-completion-20261216/' + identifier
    report = {'scope': 'matched operational restore + real Spark checkpoint resume; synthetic events only in clone',
              'backup_id': backup_id, 'production_mutations': False, 'gpu_used': False}
    try:
        run(dc + ['create'])
        # Populate only the newly created broker's volume; the extracted source stays read-only.
        run(['docker', 'run', '--rm', '--user', '0', '--entrypoint', 'sh',
             '-v', project + '_kafka:/target', '-v', str(source / 'kafka-data') + ':/source:ro',
             'apache/kafka:3.9.0', '-c', 'cp -a /source/. /target/ && chown -R 1000:1000 /target'])
        run(dc + ['start'])
        for _ in range(60):
            ready = subprocess.run(['docker', 'exec', pg, 'pg_isready', '-U', 'recovery_admin'], capture_output=True)
            if ready.returncode == 0:
                break
            time.sleep(1)
        for filename, command in [
            ('postgres/globals.sql', ['psql', '-v', 'ON_ERROR_STOP=1', '-U', 'recovery_admin', '-d', 'postgres']),
        ]:
            with open(source / filename, 'rb') as stream:
                run(['docker', 'exec', '-i', pg, *command], stdin=stream)
        run(['docker', 'exec', pg, 'createdb', '-U', 'recovery_admin', database])
        with open(source / 'postgres/database.dump', 'rb') as stream:
            run(['docker', 'exec', '-i', pg, 'pg_restore', '--exit-on-error', '-U', 'recovery_admin', '-d', database],
                stdin=stream)
        uri = 'postgresql://recovery_admin:isolated_restore_fixture@127.0.0.1:57440/' + database
        store = Store(uri)
        report['postgres_restore'] = verify(source, uri)
        consumer = Consumer({'bootstrap.servers': '127.0.0.1:39092', 'group.id': identifier,
                             'enable.auto.commit': False})
        try:
            from confluent_kafka import TopicPartition
            observed = []
            for line in snapshot['kafka_end_offsets']:
                topic, part, expected = line.rsplit(':', 2)
                _, end = consumer.get_watermark_offsets(TopicPartition(topic, int(part)), timeout=60, cached=False)
                if end != int(expected):
                    raise ValueError('RESTORED_KAFKA_OFFSETS_MISMATCH')
                observed.append(line)
            report['restored_kafka_partitions'] = len(observed)
        finally:
            consumer.close()
        # Reverse forwards point exclusively to the isolated local broker and DB.
        run(['ssh', '-F', '/dev/null', '-p', '6418', '-S', socket, '-O', 'forward',
             '-R', '127.0.0.1:57440:127.0.0.1:57440', '-R', '127.0.0.1:39092:127.0.0.1:39092',
             'root@103.238.234.214'])
        forwarded = True
        buffer = io.BytesIO()
        with tarfile.open(fileobj=buffer, mode='w:gz') as archive:
            archive.add(source / 'platform-data/checkpoints/live', arcname='checkpoints/live')
        encoded = base64.b64encode(buffer.getvalue()).decode()
        remote(f'import base64,io,tarfile\nfrom pathlib import Path\np=Path({remote_dir!r});p.mkdir(parents=True,mode=0o700)\n'
               f'with tarfile.open(fileobj=io.BytesIO(base64.b64decode({encoded!r})),mode="r:gz") as a:'
               'a.extractall(p,filter="data")\n', socket)
        nodes = json.loads((Path(__file__).resolve().parents[2] / 'config/cameras/cohort-28.json').read_text())['node_ids']
        tick = int(time.time() // 60) * 60 - 300
        events = [CountEvent(event_id=digest([f'{identifier}-{node}-{second}', identifier]),
            image_id=f'{identifier}-{node}-{second}', camera_id=node, detector_id=identifier,
            captured_at=__import__('datetime').datetime.fromtimestamp(tick + second, __import__('datetime').timezone.utc),
            status='error' if second == 31 else 'ok', counts=None if second == 31 else [2 if second == 5 else 4, 0, 2, 0],
            error='DRILL_IMAGE_ERROR' if second == 31 else None).model_dump(mode='json')
            for node in nodes for second in (5, 18, 31)]
        producer = Producer({'bootstrap.servers': '127.0.0.1:39092', 'enable.idempotence': True,
                             'delivery.timeout.ms': 60000})
        def publish():
            errors = []
            for event in events:
                producer.produce('traffic.live.counts.v1', key=event['camera_id'], value=canonical(event),
                                 on_delivery=lambda error, _: errors.append(str(error)) if error else None)
                producer.poll(0)
            if producer.flush(65) or errors:
                raise RuntimeError('RESTORE_DRILL_COUNT_DELIVERY_FAILED')
        run_args = ['docker', 'run', '--rm', '--name', 'traffic-spark-' + identifier,
            '--network', 'host', '--memory', '1g', '--cpus', '0.75',
            '-e', 'DATABASE_URL=' + uri, '-e', 'KAFKA_SERVERS=127.0.0.1:39092', '-e', 'LANE=live',
            '-e', 'CHECKPOINT_DIR=/data/checkpoints/live', '-e', 'SPARK_MASTER=local[1]',
            '-e', 'SPARK_DRIVER_MEMORY=512m', '-e', 'SPARK_PARTITIONS=2',
            '-v', remote_dir + ':/data', 'traffic-platform-spark:0.1.0', '--available-now']
        def spark():
            code = 'import subprocess,json\nfrom pathlib import Path\n'
            code += f'args={run_args!r}\np=Path({remote_dir!r})\n'
            code += 'before=json.loads((p/"checkpoints/live/metadata").read_text())["id"]\n'
            code += 'r=subprocess.run(args,capture_output=True,text=True,timeout=600)\n'
            code += '(p/"spark.log").write_text(r.stdout+r.stderr)\n'
            code += 'after=json.loads((p/"checkpoints/live/metadata").read_text())["id"]\n'
            code += 'print(json.dumps({"exit_code":r.returncode,"query_id_before":before,"query_id_after":after}))\n'
            result = json.loads(remote(code, socket, timeout=660))
            if result['exit_code'] or result['query_id_before'] != result['query_id_after']:
                raise ValueError('RESTORED_SPARK_DID_NOT_RESUME_SAME_QUERY')
            return result
        publish()
        report['first_resume'] = spark()
        publish()  # offsets advance again, but deterministic event IDs must not duplicate PG rows.
        report['duplicate_replay_resume'] = spark()
        with store.connect() as conn:
            counts = conn.execute("SELECT count(*) AS n FROM count_events WHERE detector_id=%s", (identifier,)).fetchone()['n']
            minutes = conn.execute('SELECT * FROM minute_features WHERE detector_id=%s', (identifier,)).fetchall()
            dirty = conn.execute('SELECT count(*) AS n FROM dirty_minutes WHERE detector_id=%s', (identifier,)).fetchone()['n']
        if counts != 84 or len(minutes) != 28 or dirty or any(row['revision'] != 3 or row['valid_images'] != 2
            or row['error_images'] != 1 or row['eligible'] or row['counts'] != [3., 0., 2., 0.] for row in minutes):
            raise ValueError('RESTORE_DRILL_SPARK_AGGREGATE_OR_RETRY_MISMATCH')
        report.update(passed=True, new_test_counts=counts, camera_minutes=len(minutes), dirty_minutes=dirty,
                      same_checkpoint_query_id=True, synthetic_counts_never_published_to_production=True)
        return report
    finally:
        if forwarded:
            subprocess.run(['ssh', '-F', '/dev/null', '-p', '6418', '-S', socket, '-O', 'cancel',
                '-R', '127.0.0.1:57440:127.0.0.1:57440', '-R', '127.0.0.1:39092:127.0.0.1:39092',
                'root@103.238.234.214'], stdout=log, stderr=log)
        run(dc + ['down', '-v'])  # Only this UUID's isolated test volumes.
        log.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', type=Path, required=True)
    parser.add_argument('--work', type=Path, required=True)
    parser.add_argument('--socket', default='/tmp/traffic-progress-ssh')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--execute', action='store_true')
    args = parser.parse_args()
    if not args.execute:
        print(json.dumps({'state': 'NOT_RUN', 'scope': __doc__}))
    else:
        result = execute(args.source.resolve(), args.work.resolve(), args.socket)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(result, indent=2))
        print(json.dumps({key: result[key] for key in ('passed', 'backup_id', 'new_test_counts', 'camera_minutes')}))
