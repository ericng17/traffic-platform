"""Prepare, start, drain and replace rented GPU workers for the 28-camera live lane."""

import argparse
from datetime import datetime, timezone
import hashlib
import getpass
import io
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import tarfile
import tempfile
import time
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG = ROOT / 'data/deploy/gpu28/pool.json'


def load(path):
    config = json.loads(path.read_text())
    if config.get('schema_version') != 1 or not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', config['group_suffix']):
        raise ValueError('INVALID_GPU_POOL_CONFIG')
    if not config['root'].startswith('/') or '..' in Path(config['root']).parts:
        raise ValueError('INVALID_GPU_POOL_ROOT')
    seen = set()
    for name, worker in config['workers'].items():
        if (not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', name)
                or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*', worker['host'])
                or not re.fullmatch(r'[A-Za-z0-9_][A-Za-z0-9_-]*', worker['user'])
                or not 1 <= worker['port'] <= 65535 or type(worker['gpu']) is not int or worker['gpu'] < 0):
            raise ValueError('INVALID_GPU_POOL_ENDPOINT')
        identity = (worker['host'], worker['port'], worker['gpu'])
        if identity in seen:
            raise ValueError('DUPLICATE_GPU_POOL_DEVICE')
        seen.add(identity)
    for key in ('known_hosts', 'worker_env_file', 'vps_known_hosts'):
        value = Path(config[key]).expanduser()
        config[key] = str(value if value.is_absolute() else ROOT / value)
    return config


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode='w', dir=path.parent, delete=False) as temporary:
        json.dump(value, temporary, indent=2)
        temporary.write('\n')
        temp = Path(temporary.name)
    temp.chmod(0o600)
    temp.replace(path)


def ssh_args(config, name):
    worker = config['workers'][name]
    known = Path(config['known_hosts']).expanduser().resolve()
    known.parent.mkdir(parents=True, exist_ok=True)
    return ['ssh', '-F', '/dev/null', '-i', str(Path(config['ssh_key']).expanduser()),
            '-p', str(worker['port']), '-o', 'IdentitiesOnly=yes', '-o', 'BatchMode=yes',
            '-o', 'ConnectTimeout=12', '-o', 'ServerAliveInterval=15', '-o', 'ServerAliveCountMax=3',
            '-o', 'StrictHostKeyChecking=accept-new', '-o', 'UserKnownHostsFile=' + str(known),
            worker['user'] + '@' + worker['host']]


def remote(config, name, command, payload=None, capture=True, timeout=60):
    result = subprocess.run(ssh_args(config, name) + [shlex.join(command)], input=payload,
                            stdout=subprocess.PIPE if capture else None,
                            stderr=subprocess.PIPE if capture else None, timeout=timeout)
    if result.returncode:
        # SSH diagnostics contain endpoint/path data, never the stdin credential payload.
        detail = result.stderr.decode(errors='replace')[-1800:] if capture else ''
        raise RuntimeError('GPU_POOL_REMOTE_FAILED: ' + detail)
    return result.stdout.decode() if capture else None


def python(config, name, source, payload=None, timeout=60, capture=True):
    return remote(config, name, ['python3', '-c', source], payload, capture, timeout)


def probe(config, name):
    source = """
import importlib.util,json,os,shutil,subprocess
from pathlib import Path
result={'gpu':subprocess.check_output(['nvidia-smi','--query-gpu=name,memory.total,driver_version',
'--format=csv,noheader'],text=True).strip(),'free_disk_bytes':shutil.disk_usage('/workspace').free,
'python':subprocess.check_output(['python3','--version'],text=True).strip(),
'uv':shutil.which('uv'),'tmux':shutil.which('tmux')}
print(json.dumps(result))
"""
    return json.loads(python(config, name, source))


def package(include_weights=True):
    paths = list((ROOT / 'src/traffic_platform').rglob('*.py'))
    paths += [ROOT / name for name in ('pyproject.toml', 'uv.lock', 'config/detector-28.json',
              'config/cameras/cohort-28.json', 'artifacts/yolo/best_counting.pt',
              'artifacts/yolo/roi_approved.json')]
    detector = json.loads((ROOT / 'config/detector-28.json').read_text())
    for field in ('weights', 'roi'):
        path = (ROOT / 'config' / detector[field]).resolve()
        if hashlib.sha256(path.read_bytes()).hexdigest() != detector[field + '_sha256']:
            raise ValueError('GPU_POOL_ARTIFACT_CHECKSUM_MISMATCH')
    manifest = {str(path.relative_to(ROOT)): hashlib.sha256(path.read_bytes()).hexdigest() for path in paths}
    output = io.BytesIO()
    with tarfile.open(fileobj=output, mode='w:gz') as archive:
        for path in paths:
            if not include_weights and path == ROOT / 'artifacts/yolo/best_counting.pt':
                continue
            archive.add(path, arcname=str(path.relative_to(ROOT)), recursive=False)
        content = json.dumps(manifest).encode()
        info = tarfile.TarInfo('pool-source-manifest.json')
        info.size = len(content)
        archive.addfile(info, io.BytesIO(content))
    return output.getvalue()


def prepare(config, name, source_only=False):
    report = probe(config, name)
    if report['free_disk_bytes'] < 8 * 1024**3 or not report['uv'] or not report['tmux']:
        raise ValueError('GPU_POOL_PREPARE_REQUIRES_8_GIB_UV_TMUX')
    root = config['root']
    source = '''
import hashlib,json,sys,tarfile
from pathlib import Path
root=Path(ROOT);root.mkdir(parents=True,exist_ok=True)
for status in (root/'.workers').glob('*/status.json'):
 data=json.loads(status.read_text())
 command=Path('/proc/'+str(data.get('pid',0))+'/cmdline')
 if command.exists() and b'traffic_platform.gpu_agent' in command.read_bytes():
  raise ValueError('DRAIN_WORKERS_BEFORE_UPDATING_HOST')
with tarfile.open(fileobj=sys.stdin.buffer,mode='r|gz') as archive:
 for member in archive:
  path=(root/member.name).resolve()
  if not member.isfile() or not path.is_relative_to(root):raise ValueError('UNSAFE_GPU_POOL_PACKAGE')
  path.parent.mkdir(parents=True,exist_ok=True)
  path.write_bytes(archive.extractfile(member).read())
for name,checksum in json.loads((root/'pool-source-manifest.json').read_text()).items():
 if hashlib.sha256((root/name).read_bytes()).hexdigest()!=checksum:raise ValueError('GPU_POOL_PACKAGE_CORRUPT')
print('GPU pool source verified',flush=True)
'''.replace('ROOT', repr(root))
    python(config, name, source, package(include_weights=not source_only), capture=False, timeout=300)
    if not source_only:
        remote(config, name, ['env', 'UV_NO_CACHE=1', 'UV_PROJECT_ENVIRONMENT=' + root + '/.venv',
                              'uv', 'sync', '--project', root, '--frozen', '--no-dev', '--extra', 'gpu-blackwell'],
               capture=False, timeout=1200)
    command = [root + '/.venv/bin/python', '-m', 'traffic_platform.cli', 'detector-info',
               '--config', root + '/config/detector-28.json', '--cohort', root + '/config/cameras/cohort-28.json']
    # Ultralytics can print a first-run settings message before the CLI JSON result.
    report = json.loads(remote(config, name, command, timeout=120).strip().splitlines()[-1])
    expected = config.get('detector_id')
    if expected and report['detector_id'] != expected:
        raise ValueError('GPU_POOL_DETECTOR_ID_MISMATCH')
    config['detector_id'] = report['detector_id']
    source = '''
import json,subprocess
from pathlib import Path
root=Path(ROOT)/'.secrets';root.mkdir(exist_ok=True,mode=0o700);root.chmod(0o700)
key=root/'vps_ed25519'
if not key.exists():subprocess.run(['ssh-keygen','-q','-t','ed25519','-N','','-f',str(key)],check=True)
print(json.dumps({'vps_public_key':key.with_suffix('.pub').read_text().strip()}))
'''.replace('ROOT', repr(root))
    key = json.loads(python(config, name, source))
    config['workers'][name].update(key)
    save(ROOT / 'data/deploy/gpu28' / (name + '-runtime.json'), report)
    return {'worker_id': name, 'runtime': report, **key}


def install_config(config, name):
    worker = config['workers'][name]
    if not config.get('detector_id') or not config.get('start_at'):
        raise ValueError('GPU_POOL_RUNTIME_AND_INITIAL_START_AT_REQUIRED')
    root = config['root']
    result = {key: config[key] for key in ('detector_id', 'group_suffix', 'start_at', 'batch_size',
                                         'download_workers', 'cache_max_bytes', 'vps_target', 'vps_port')}
    result.update(root=root, state=root + '/.workers/' + name, worker_id=name, gpu=worker['gpu'],
                  env_file=root + '/.secrets/worker.env', max_run_seconds=worker.get('max_run_seconds', 0))
    for filename in ('worker_env_file', 'vps_known_hosts'):
        if not Path(config[filename]).expanduser().is_file():
            raise ValueError('GPU_POOL_CONNECTION_FILE_MISSING: ' + config[filename])
    payload = {'config': result, 'env': Path(config['worker_env_file']).expanduser().read_text(),
               'known_hosts': Path(config['vps_known_hosts']).expanduser().read_text(),
               'agent_source': (ROOT / 'src/traffic_platform/gpu_agent.py').read_text()}
    source = '''
import hashlib,json,sys
from pathlib import Path
payload=json.load(sys.stdin);config=payload['config'];root=Path(config['root'])
state=Path(config['state']);state.mkdir(parents=True,exist_ok=True)
status=state/'status.json';config_path=state/'config.json'
if status.exists() and config_path.exists() and json.loads(config_path.read_text())!=config:
 saved=json.loads(status.read_text());process=Path('/proc/'+str(saved.get('pid',0))+'/cmdline')
 if process.exists() and b'traffic_platform.gpu_agent' in process.read_bytes():
  raise ValueError('DRAIN_WORKER_BEFORE_CHANGING_CONFIG')
agent=root/'src/traffic_platform/gpu_agent.py'
if agent.read_text()!=payload['agent_source']:
 for status in (root/'.workers').glob('*/status.json'):
  saved=json.loads(status.read_text());process=Path('/proc/'+str(saved.get('pid',0))+'/cmdline')
  if process.exists() and b'traffic_platform.gpu_agent' in process.read_bytes():
   raise ValueError('DRAIN_WORKERS_BEFORE_UPDATING_AGENT')
 agent.write_text(payload['agent_source'])
 manifest=root/'pool-source-manifest.json';entries=json.loads(manifest.read_text())
 entries['src/traffic_platform/gpu_agent.py']=hashlib.sha256(agent.read_bytes()).hexdigest()
 manifest.write_text(json.dumps(entries,indent=2))
for path,content in [(root/'.secrets/worker.env',payload['env']),
 (root/'.secrets/vps-known-hosts',payload['known_hosts']),
 (state/'config.json',json.dumps(config,indent=2))]:
 path.write_text(content);path.chmod(0o600)
print(json.dumps({'configured':config['worker_id']}))
'''
    python(config, name, source, json.dumps(payload).encode())
    return result


def agent(config, name, command):
    root = config['root']
    return json.loads(remote(config, name, [root + '/.venv/bin/python', '-m', 'traffic_platform.gpu_agent',
                                            command, '--config', root + '/.workers/' + name + '/config.json'],
                             timeout=210 if command == 'drain' else 30))


def verify_detector(config, name, samples, hf_env=None, local_hf_auth=False):
    """A read-only GPU sample comparison; does not publish counts or move offsets."""
    root = config['root']
    files = {str(path): (ROOT / path).read_text() for path in
             ('src/traffic_platform/detector_compatibility.py', 'artifacts/yolo/inference_policy.json',
              'config/artifacts-28.json')}
    files['data/validation/detector-parity/samples.json'] = samples.read_text()
    token = None
    if local_hf_auth:
        token = subprocess.check_output([str(ROOT / '.venv/bin/python'), '-c',
            'from huggingface_hub import get_token; print(get_token() or "", end="")'], text=True)
        if not token:
            raise ValueError('DETECTOR_PARITY_HF_TOKEN_MISSING')
    if hf_env:
        for line in hf_env.read_text().splitlines():
            if line.startswith('HF_TOKEN='):
                values = shlex.split(line.partition('=')[2], comments=True)
                token = values[0] if len(values) == 1 else None
        if not token:
            raise ValueError('DETECTOR_PARITY_HF_TOKEN_MISSING')
    source = '''
import json,sys,subprocess
from pathlib import Path
from traffic_platform.gpu_agent import environment
payload=json.load(sys.stdin);root=Path(ROOT)
for name,content in payload['files'].items():
 path=root/name;path.parent.mkdir(parents=True,exist_ok=True);path.write_text(content)
config=json.loads((root/'.workers/WORKER/config.json').read_text())
command=[str(root/'.venv/bin/python'),'-m','traffic_platform.detector_compatibility',
 '--reference-policy','artifacts/yolo/inference_policy.json','--artifacts-manifest','config/artifacts-28.json',
 '--samples','data/validation/detector-parity/samples.json',
 '--output','data/validation/detector-parity/report.json']
env=environment(config)
if payload.get('token'):env['HF_TOKEN']=payload['token']
result=subprocess.run(command,cwd=root,env=env,text=True,capture_output=True,timeout=300)
report=root/'data/validation/detector-parity/report.json'
if result.returncode:raise ValueError('DETECTOR_PARITY_FAILED: '+result.stdout[-1500:]+result.stderr[-1000:])
print(report.read_text())
'''.replace('ROOT', repr(root)).replace('WORKER', name)
    return json.loads(remote(config, name, [root + '/.venv/bin/python', '-c', source],
                             json.dumps({'files': files, 'token': token}).encode(), timeout=330))


def connect(config, name):
    """Authorize the pod's forwarding key and a scoped PostgreSQL writer on the VPS."""
    import secrets
    worker = config['workers'][name]
    public_key = worker.get('vps_public_key', '')
    if not public_key.startswith('ssh-ed25519 ') or '\n' in public_key:
        raise ValueError('PREPARE_GPU_BEFORE_CONNECT')
    env_path = Path(config['worker_env_file'])
    env_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    if not env_path.exists():
        password = secrets.token_urlsafe(32)
        descriptor = os.open(env_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        with os.fdopen(descriptor, 'w') as stream:
            stream.write('DATABASE_URL=postgresql://traffic_yolo_pool28:' + password
                         + '@127.0.0.1:56432/traffic_platform\nKAFKA_SERVERS=127.0.0.1:29092\nLANE=live\n')
    from urllib.parse import urlsplit
    env_content = env_path.read_text()
    database = next(line.partition('=')[2] for line in env_content.splitlines() if line.startswith('DATABASE_URL='))
    password = urlsplit(database).password
    if urlsplit(database).username != 'traffic_yolo_pool28' or not re.fullmatch(r'[A-Za-z0-9_-]+', password or ''):
        raise ValueError('UNEXPECTED_GPU_POOL_DATABASE_ROLE')
    payload = {'public_key': public_key, 'password': password, 'worker_env': env_content, 'pool': config}
    source = r'''
import json,sys,subprocess
from pathlib import Path
payload=json.load(sys.stdin)
password=payload['password']
assert all(c.isalnum() or c in '_-' for c in password)
sql="""DO $$ BEGIN IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname='traffic_yolo_pool28') THEN
CREATE ROLE traffic_yolo_pool28 LOGIN; END IF; END $$;
ALTER ROLE traffic_yolo_pool28 PASSWORD '"""+password+"""' NOCREATEDB NOCREATEROLE NOREPLICATION;
GRANT CONNECT ON DATABASE traffic_platform TO traffic_yolo_pool28;
GRANT USAGE ON SCHEMA public TO traffic_yolo_pool28;
GRANT SELECT ON image_count_records TO traffic_yolo_pool28;
GRANT SELECT,INSERT ON outbox,dead_letters TO traffic_yolo_pool28;"""
subprocess.run(['docker','exec','-i','traffic-platform-postgres-1','psql','-q','-v','ON_ERROR_STOP=1',
 '-U','traffic','-d','traffic_platform'],input=sql,text=True,check=True,stdout=subprocess.DEVNULL)
folder=Path('/root/.ssh');folder.mkdir(exist_ok=True,mode=0o700)
path=folder/'authorized_keys';old=path.read_text() if path.exists() else ''
key=payload['public_key']
entry='restrict,port-forwarding,command="/bin/false",permitopen="127.0.0.1:29092",permitopen="127.0.0.1:56432" '+key
if key.split()[1] not in old:
 with path.open('a') as target:target.write('\n'+entry+'\n')
path.chmod(0o600)
root=Path('/opt/traffic-platform/.secrets');root.mkdir(exist_ok=True,mode=0o700)
for filename,content in [('gpu28-worker.env',payload['worker_env']),('gpu28-pool.json',json.dumps(payload['pool'],indent=2))]:
 path=root/filename;path.write_text(content);path.chmod(0o600)
print(json.dumps({'connected':True,'forwarding_key_authorized':True,'postgres_role':'traffic_yolo_pool28'}))
'''
    login_password = getpass.getpass('VPS SSH password: ')
    with tempfile.TemporaryDirectory(prefix='gpu-pool-vps-') as directory:
        askpass = Path(directory) / 'askpass'
        askpass.write_text('#!/bin/sh\nprintf "%s\\n" "$GPU_POOL_VPS_PASSWORD"\n')
        askpass.chmod(0o700)
        env = dict(os.environ, SSH_ASKPASS=str(askpass), SSH_ASKPASS_REQUIRE='force',
                   GPU_POOL_VPS_PASSWORD=login_password)
        args = ['ssh', '-F', '/dev/null', '-p', str(config['vps_port']), '-o', 'StrictHostKeyChecking=yes',
                '-o', 'ConnectTimeout=10', '-o', 'NumberOfPasswordPrompts=1',
                '-o', 'PreferredAuthentications=password,keyboard-interactive', config['vps_target'],
                shlex.join(['python3', '-c', source])]
        output = subprocess.run(args, input=json.dumps(payload).encode(), env=env, capture_output=True, timeout=45)
        if output.returncode:
            raise RuntimeError('GPU_POOL_VPS_CONNECT_FAILED: ' + output.stderr.decode(errors='replace')[-1200:])
    host = config['vps_target'].split('@')[-1]
    known = subprocess.check_output(['ssh-keygen', '-F', f'[{host}]:{config["vps_port"]}',
                                     '-f', str(Path.home() / '.ssh/known_hosts')], text=True)
    Path(config['vps_known_hosts']).write_text(known)
    Path(config['vps_known_hosts']).chmod(0o600)
    if config.get('start_at'):
        install_config(config, name)
    return json.loads(output.stdout)


def release_pod(pod_id):
    token = os.environ.get('RUNPOD_API_KEY')
    if not token or not re.fullmatch(r'[A-Za-z0-9_-]+', pod_id or ''):
        raise ValueError('GPU_POOL_RELEASE_REQUIRES_POD_ID_AND_RUNPOD_API_KEY')
    request = Request('https://api.runpod.io/v2/pods/' + pod_id + '/action',
                      data=json.dumps({'action': 'stop'}).encode(),
                      headers={'Authorization': 'Bearer ' + token, 'Content-Type': 'application/json'}, method='POST')
    with urlopen(request, timeout=30) as response:
        response.read(65536)
    return {'pod_id': pod_id, 'stop_requested': True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, default=DEFAULT_CONFIG)
    commands = parser.add_subparsers(dest='command', required=True)
    init = commands.add_parser('init')
    init.add_argument('--from-file', type=Path, default=ROOT / 'config/gpu-pool.example.json')
    add = commands.add_parser('add')
    add.add_argument('name')
    add.add_argument('--host', required=True)
    add.add_argument('--port', type=int, required=True)
    add.add_argument('--user', default='root')
    add.add_argument('--gpu', type=int, default=0)
    add.add_argument('--pod-id', default='')
    switch = commands.add_parser('switch')
    switch.add_argument('old')
    switch.add_argument('new')
    parity = commands.add_parser('verify-detector')
    parity.add_argument('name')
    parity.add_argument('--samples', type=Path, required=True)
    parity.add_argument('--hf-env', type=Path, help='Optional private-input token; child environment only, never saved on GPU')
    parity.add_argument('--local-hf-auth', action='store_true', help='Use local HF login for the comparison child only')
    for command in ('probe', 'prepare', 'connect', 'start', 'drain', 'status', 'logs', 'release'):
        action = commands.add_parser(command)
        action.add_argument('name')
        if command == 'start':
            action.add_argument('--max-run-seconds', type=int)
            action.add_argument('--start-at', help='Initial UTC cutoff for this shared group, only set once')
        if command == 'prepare':
            action.add_argument('--source-only', action='store_true')
        if command == 'release':
            action.add_argument('--stop-pod', action='store_true')
    args = parser.parse_args()
    if args.command == 'init':
        if args.config.exists():
            raise ValueError('GPU_POOL_CONFIG_ALREADY_EXISTS')
        config = load(args.from_file)
        save(args.config, config)
        print(json.dumps({'config': str(args.config)}))
        return
    config = load(args.config)
    if args.command == 'add':
        if args.name in config['workers']:
            raise ValueError('GPU_POOL_WORKER_ALREADY_REGISTERED')
        config['workers'][args.name] = dict(host=args.host, port=args.port, user=args.user, gpu=args.gpu,
                                             pod_id=args.pod_id, max_run_seconds=0)
        with tempfile.NamedTemporaryFile(mode='w', suffix='.json') as test:
            json.dump(config, test)
            test.flush()
            load(Path(test.name))
        save(args.config, config)
        result = {'registered': args.name}
    elif args.command == 'prepare':
        result = prepare(config, args.name, args.source_only)
        save(args.config, config)
    elif args.command == 'connect':
        result = connect(config, args.name)
    elif args.command == 'probe':
        result = probe(config, args.name)
    elif args.command == 'verify-detector':
        result = verify_detector(config, args.name, args.samples, args.hf_env, args.local_hf_auth)
        save(ROOT / 'data/deploy/gpu28' / (args.name + '-compatibility.json'), result)
        result = {key: value for key, value in result.items() if key not in ('samples', 'node_ids')}
    elif args.command == 'logs':
        path = config['root'] + '/.workers/' + args.name + '/worker.log'
        source = ('import json,re;from pathlib import Path;p=Path(' + repr(path) + ');'
                  'f=p.open("rb");f.seek(max(0,p.stat().st_size-16384));text=f.read().decode(errors="replace");'
                  'print(json.dumps({"log":re.sub(r"postgresql://[^\\s]+","postgresql://[redacted]",text)}))')
        result = json.loads(python(config, args.name, source))
    elif args.command == 'switch':
        if args.old == args.new:
            raise ValueError('GPU_POOL_SWITCH_REQUIRES_TWO_WORKERS')
        install_config(config, args.new)
        if agent(config, args.new, 'status')['process_running']:
            raise ValueError('GPU_POOL_TARGET_ALREADY_RUNNING')
        agent(config, args.old, 'drain')
        try:
            agent(config, args.new, 'start')
            deadline = time.monotonic() + 60
            while True:
                result = agent(config, args.new, 'status')
                if result['process_running'] and result.get('child_pid') and result.get('last_batch_at'):
                    break
                if time.monotonic() >= deadline:
                    raise TimeoutError('NEW_GPU_WORKER_NOT_PROCESSING')
                time.sleep(2)
        except Exception:
            try:
                agent(config, args.new, 'drain')
            finally:
                agent(config, args.old, 'start')
            raise
    elif args.command == 'start':
        if args.start_at:
            if args.start_at == 'now':
                args.start_at = datetime.now(timezone.utc).isoformat()
            moment = datetime.fromisoformat(args.start_at.replace('Z', '+00:00'))
            if moment.tzinfo is None:
                raise ValueError('GPU_POOL_CUTOFF_REQUIRES_TIMEZONE')
            if config.get('start_at') and config['start_at'] != args.start_at:
                raise ValueError('GPU_POOL_INITIAL_CUTOFF_ALREADY_PINNED')
            config['start_at'] = args.start_at
        if args.max_run_seconds is not None:
            config['workers'][args.name]['max_run_seconds'] = args.max_run_seconds
        install_config(config, args.name)
        result = agent(config, args.name, 'start')
        save(args.config, config)
    elif args.command == 'release':
        if args.stop_pod and (not os.getenv('RUNPOD_API_KEY') or not config['workers'][args.name].get('pod_id')):
            raise ValueError('GPU_POOL_RELEASE_REQUIRES_POD_ID_AND_RUNPOD_API_KEY')
        result = agent(config, args.name, 'drain')
        if args.stop_pod:
            result['provider'] = release_pod(config['workers'][args.name]['pod_id'])
    else:
        result = agent(config, args.name, args.command)
    print(json.dumps(result, indent=2))


if __name__ == '__main__':
    import fcntl
    DEFAULT_CONFIG.parent.mkdir(parents=True, exist_ok=True)
    with (DEFAULT_CONFIG.parent / 'management.lock').open('a') as management:
        fcntl.flock(management, fcntl.LOCK_EX)
        main()
