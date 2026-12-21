#!/usr/bin/env python3
"""Publish authenticated operations UIs and a restricted GPU log reader on the existing domain."""

import argparse
from datetime import datetime, timezone
import getpass
import importlib.util
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[2]
FILES = ('infra/caddy/Caddyfile', 'infra/compose.forecast-domain.yaml', 'infra/compose.monitoring.domain.yaml',
         'infra/compose.crawler.domain.yaml', 'infra/compose.logs.yaml', 'infra/operations/index.html',
         'infra/operations/style.css', 'infra/operations/gpu-index.html', 'infra/operations/gpu.js',
         'src/traffic_platform/crawler_web/index.html', 'src/traffic_platform/crawler_web/app.js',
         'scripts/ops/gpu_log_snapshot.py', 'infra/systemd/traffic-gpu-log-snapshot.service',
         'infra/systemd/traffic-gpu-log-snapshot.timer', 'scripts/ops/deploy_operations_domain.py',
         'scripts/ops/deploy_forecast_domain.py', 'docs/OPERATIONS_DOMAIN_RUNBOOK.md', 'docs/FORECAST_DOMAIN_RUNBOOK.md')

REMOTE_PREPARE = r'''
import json,os,pathlib,re,subprocess,sys
p=json.load(sys.stdin);root=pathlib.Path('/opt/traffic-platform');os.chdir(root)
def run(args,**kw):return subprocess.check_output(args,text=True,stderr=subprocess.DEVNULL,**kw)
api=json.loads(run(['docker','inspect','traffic-platform-api-1']))[0]
env=dict(s.split('=',1) for s in api['Config']['Env'] if '=' in s)
if not env.get('API_TOKEN'):raise RuntimeError('API_AUTH_MISSING')
backup=root/'data/deploy/operations-domain/before';backup.mkdir(parents=True,exist_ok=True)
for name,body in p['files'].items():
 path=root/name
 if pathlib.PurePosixPath(name).is_absolute() or '..' in pathlib.PurePosixPath(name).parts:raise RuntimeError('UPLOAD_PATH_GUARD')
 if path.exists() and not (backup/name).exists():
  (backup/name).parent.mkdir(parents=True,exist_ok=True);(backup/name).write_bytes(path.read_bytes())
 path.parent.mkdir(parents=True,exist_ok=True);path.write_text(body)
secret=root/'.secrets';secret.mkdir(exist_ok=True,mode=0o700)
(secret/'operations-access.json').write_text(json.dumps(p['access'],indent=2)+'\n');(secret/'operations-access.json').chmod(0o600)
domain_env=secret/'forecast-domain.env'
if not (backup/'forecast-domain.env').exists():
 (backup/'forecast-domain.env').write_bytes(domain_env.read_bytes());(backup/'forecast-domain.env').chmod(0o600)
hashed=run(['docker','exec','-i','traffic-forecast-ingress-proxy-1','caddy','hash-password'],input=p['access']['password']+'\n').strip()
current=dict(s.split('=',1) for s in domain_env.read_text().splitlines() if '=' in s)
image=current['FORECAST_PROXY_IMAGE'].strip().strip("'").strip('"')
dozzle=json.loads(run(['docker','inspect','traffic-dozzle']))[0]
digests=json.loads(run(['docker','image','inspect',dozzle['Image']]))[0].get('RepoDigests') or []
dozzle_image=digests[0] if digests else dozzle['Config']['Image']
values={'FORECAST_DOMAIN':p['domain'],'FORECAST_PROXY_IMAGE':image,'DOZZLE_IMAGE':dozzle_image,
 'OPS_USERNAME':p['access']['username'],'OPS_PASSWORD_HASH':hashed,'PLATFORM_API_TOKEN':env['API_TOKEN']}
def quote(value):return "'"+value.replace("'", "\\'")+"'"
domain_env.write_text(''.join(k+'='+quote(v)+'\n' for k,v in values.items()));domain_env.chmod(0o600)
key=secret/'gpu28-log-reader'
if not key.exists():subprocess.run(['ssh-keygen','-q','-t','ed25519','-N','','-f',str(key),'-C','traffic28-operations-log-reader'],check=True)
key.chmod(0o600)
(secret/'gpu28-log-known-hosts').write_text(p['known_hosts']);(secret/'gpu28-log-known-hosts').chmod(0o600)
gpu_dir=root/'data/operations/gpu28';gpu_dir.mkdir(parents=True,exist_ok=True)
(gpu_dir/'index.html').write_text(p['files']['infra/operations/gpu-index.html'])
reader={'host':p['gpu']['host'],'port':p['gpu']['port'],'user':p['gpu']['user'],'key':str(key),
 'known_hosts':str(secret/'gpu28-log-known-hosts'),'output':str(gpu_dir/'status.json')}
(secret/'gpu28-log-reader.json').write_text(json.dumps(reader,indent=2)+'\n');(secret/'gpu28-log-reader.json').chmod(0o600)
state={'services':{}}
for name in ('traffic-platform-grafana-1','traffic-platform-prometheus-1','traffic-camera-crawler-crawler-ui-1'):
 d=json.loads(run(['docker','inspect',name]))[0];labels=d['Config']['Labels']
 state['services'][name]={'project':labels['com.docker.compose.project'],
  'files':labels['com.docker.compose.project.config_files'].split(','),
  'envfiles':labels.get('com.docker.compose.project.environment_file','').split(',')}
(root/'data/deploy/operations-domain/runtime.json').write_text(json.dumps(state,indent=2)+'\n')
print('OPS_RESULT '+json.dumps({'public_key':key.with_suffix('.pub').read_text().strip(),'dozzle_image':dozzle_image}))
'''

REMOTE_APPLY = r'''
import base64,datetime,json,os,pathlib,subprocess,sys,time
from urllib.request import Request,urlopen
from urllib.error import HTTPError
p=json.load(sys.stdin);root=pathlib.Path('/opt/traffic-platform');os.chdir(root)
def run(args,timeout=90):
 r=subprocess.run(args,text=True,capture_output=True,timeout=timeout)
 if r.returncode:raise RuntimeError('DEPLOY_COMMAND_FAILED '+args[0]+' '+r.stderr[-900:])
 return r.stdout
def phase(name):print(json.dumps({'phase':name}),flush=True)
envfile=root/'.secrets/forecast-domain.env'
saved=json.loads((root/'data/deploy/operations-domain/runtime.json').read_text())
def compose(meta,overlay):
 args=['docker','compose','-p',meta['project']]
 for path in meta['envfiles']:
  if path:args+=['--env-file',path]
 args+=['--env-file',str(envfile)]
 for path in dict.fromkeys(meta['files']+[str(root/overlay)]):args+=['-f',path]
 return args
monitor=compose(saved['services']['traffic-platform-grafana-1'],'infra/compose.monitoring.domain.yaml')
crawler=compose(saved['services']['traffic-camera-crawler-crawler-ui-1'],'infra/compose.crawler.domain.yaml')
logs=['docker','compose','--env-file',str(envfile),'-f',str(root/'infra/compose.logs.yaml')]
proxy=['docker','compose','--env-file',str(envfile),'-f',str(root/'infra/compose.forecast-domain.yaml')]
for args in (monitor,crawler,logs,proxy):run(args+['config','--quiet'])
phase('compose_validated')
run(monitor+['--profile','monitoring','up','-d','--no-deps','--no-build','grafana','prometheus'],timeout=120)
phase('monitoring_subpaths_ready')
run(crawler+['up','-d','--no-deps','--no-build','crawler-ui'],timeout=90)
phase('crawler_ui_subpath_ready')
old=json.loads(run(['docker','inspect','traffic-dozzle']))[0]
if old['Config'].get('Labels',{}).get('com.docker.compose.project')!='traffic-logs':
 run(['docker','stop','--time','10','traffic-dozzle'])
 run(['docker','rename','traffic-dozzle','traffic-dozzle-before-domain-'+datetime.datetime.now().strftime('%Y%m%d%H%M%S')])
run(logs+['up','-d','--no-build'],timeout=90)
phase('docker_logs_ready')
for unit in ('traffic-gpu-log-snapshot.service','traffic-gpu-log-snapshot.timer'):
 target=pathlib.Path('/etc/systemd/system')/unit;target.write_text((root/'infra/systemd'/unit).read_text())
run(['systemctl','daemon-reload']);run(['systemctl','enable','--now','traffic-gpu-log-snapshot.timer'])
run(['systemctl','start','traffic-gpu-log-snapshot.service'],timeout=30)
snapshot=json.loads((root/'data/operations/gpu28/status.json').read_text())
if snapshot['state']!='ok':raise RuntimeError('GPU_LOG_READ_NOT_READY')
phase('restricted_gpu_log_reader_ready')
run(proxy+['run','--rm','--no-deps','proxy','caddy','validate','--config','/etc/caddy/Caddyfile'],timeout=40)
run(proxy+['up','-d','--no-build'],timeout=90)
phase('https_operations_routes_started')
base='https://'+p['domain'];basic='Basic '+base64.b64encode((p['access']['username']+':'+p['access']['password']).encode()).decode()
def get(path,authorized=True):
 try:
  with urlopen(Request(base+path,headers={'Authorization':basic} if authorized else {}),timeout=20) as r:
   return {'status':r.status,'url':r.geturl(),'body':r.read()}
 except HTTPError as exc:return {'status':exc.code,'url':exc.geturl(),'body':exc.read()}
deadline=time.monotonic()+100
while True:
 try:
  assert get('/ops/')['status']==200
  assert get('/logs/')['status']==200
  assert get('/grafana/login')['status']==200
  assert get('/prometheus/api/v1/query?query=up')['status']==200
  assert json.loads(get('/ops/gpu/status.json')['body'])['state']=='ok'
  break
 except Exception:
  if time.monotonic()>deadline:raise RuntimeError('DOMAIN_ROUTES_DID_NOT_BECOME_READY')
  time.sleep(2)
checks={}
for path in ('/ops/','/logs/','/grafana/login','/prometheus/','/ops/gpu/status.json','/ops/api/status'):
 with_auth=get(path);without=get(path,False)
 if with_auth['status']!=200 or without['status']!=401:raise RuntimeError('OPERATIONS_ROUTE_AUTH_FAILED '+path)
 checks[path]={'authorized':with_auth['status'],'unauthorized':without['status']}
for path,expected in (('/crawler/',200),('/crawler/assets/app.js',200),('/crawler/api/status',401),('/dashboard',200),('/metrics',404),('/lake/datasets',404),('/images',404)):
 actual=get(path,False)['status']
 if actual!=expected:raise RuntimeError('PUBLIC_ROUTE_BOUNDARY_FAILED '+path+' '+str(actual))
 checks[path]={'status':actual}
api=json.loads(run(['docker','inspect','traffic-platform-api-1']))[0]
api_env=dict(s.split('=',1) for s in api['Config']['Env'] if '=' in s)
with urlopen(Request(base+'/dashboard/data',headers={'Authorization':'Bearer '+api_env['API_TOKEN']}),timeout=20) as stream:
 dashboard=json.load(stream)
assert len(dashboard['cameras'])==28 and len(dashboard['models'])==3
prom=json.loads(get('/prometheus/api/v1/query?query=up')['body'])
if prom['status']!='success':raise RuntimeError('PROMETHEUS_QUERY_FAILED')
backup=root/'config/backup-hf.json'
if backup.exists():
 cfg=json.loads(backup.read_text())
 for name in ('.secrets/forecast-domain.env','.secrets/operations-access.json','.secrets/gpu28-log-reader','.secrets/gpu28-log-reader.json','.secrets/gpu28-log-known-hosts','data/operations/gpu28','data/deploy/operations-domain'):
  if name not in cfg['project_paths']:cfg['project_paths'].append(name)
 backup.write_text(json.dumps(cfg,indent=2)+'\n')
proof={'checked_at':datetime.datetime.now(datetime.timezone.utc).isoformat(),'domain':p['domain'],
 'routes':checks,'gpu_snapshot_fetched_at':snapshot['fetched_at'],'gpu_worker_id':snapshot['worker'].get('worker_id'),
 'forecast_cameras':len(dashboard['cameras']),'forecast_models':len(dashboard['models']),
 'prometheus_up':prom['data']['result'],'credentials_file':'.secrets/operations-access.json'}
(root/'data/deploy/operations-domain/verification.json').write_text(json.dumps(proof,indent=2)+'\n')
print('OPS_RESULT '+json.dumps(proof))
'''


def gpu_key_source():
    return r'''
import json,pathlib,re,shlex,sys
p=json.load(sys.stdin);public=p['public_key'];state=pathlib.Path(p['state'])
if not re.fullmatch(r'ssh-ed25519 [A-Za-z0-9+/=]+(?: [^\r\n]+)?',public):raise RuntimeError('INVALID_LOG_PUBLIC_KEY')
if not state.is_relative_to('/workspace/traffic-platform-28/.workers'):raise RuntimeError('LOG_STATE_GUARD')
source="import json,pathlib; s=pathlib.Path("+repr(str(state))+"); p=s/'worker.log'; f=p.open('rb'); f.seek(max(0,p.stat().st_size-131072)); text=f.read(131072).decode(errors='replace'); print(json.dumps({'worker':json.loads((s/'status.json').read_text()),'log':text}))"
command='python3 -c '+shlex.quote(source)
line='restrict,command="'+command.replace('\\','\\\\').replace('"','\\"')+'" '+' '.join(public.split()[:2])+' traffic28-operations-log-reader'
folder=pathlib.Path.home()/'.ssh';folder.mkdir(exist_ok=True,mode=0o700)
path=folder/'authorized_keys';old=path.read_text() if path.exists() else ''
rows=[r for r in old.splitlines() if not r.endswith(' traffic28-operations-log-reader')]
rows.append(line);path.write_text('\n'.join(rows)+'\n');path.chmod(0o600)
print(json.dumps({'restricted_log_key_installed':True,'worker_state':str(state)}))
'''


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--domain', default='hcmtraffic.duckdns.org')
    parser.add_argument('--ipv4', default='103.238.234.214')
    parser.add_argument('--port', type=int, default=6418)
    parser.add_argument('--control-path')
    parser.add_argument('--gpu-worker', default='gpu-02')
    args = parser.parse_args()
    if not re.fullmatch(r'[a-z0-9][a-z0-9.-]+[a-z0-9]', args.domain):
        raise ValueError('INVALID_OPERATIONS_DOMAIN')
    spec = importlib.util.spec_from_file_location('traffic_gpu_pool_ops', ROOT / 'scripts/ops/gpu_pool.py')
    pool_module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(pool_module)
    pool = pool_module.load(ROOT / 'data/deploy/gpu28/pool.json')
    gpu = pool['workers'][args.gpu_worker]
    access_path = ROOT / '.secrets/operations-access.json'
    access_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    if access_path.exists():
        access = json.loads(access_path.read_text())
    else:
        access = {'username': 'trafficops', 'password': secrets.token_urlsafe(24),
                  'portal': 'https://' + args.domain + '/ops/'}
        with open(access_path, 'x', opener=lambda p, f: os.open(p, f, 0o600)) as stream:
            json.dump(access, stream, indent=2)
            stream.write('\n')
    files = {name: (ROOT / name).read_text() for name in FILES}
    payload = {'domain': args.domain, 'access': access, 'files': files,
               'gpu': {k: gpu[k] for k in ('host', 'port', 'user')},
               'known_hosts': Path(pool['known_hosts']).read_text()}
    with tempfile.TemporaryDirectory(prefix='traffic-operations-deploy-') as directory:
        env = dict(os.environ)
        command = ['ssh', '-F', '/dev/null', '-o', 'StrictHostKeyChecking=yes', '-o', 'ConnectTimeout=10',
                   '-o', 'ServerAliveInterval=20', '-p', str(args.port)]
        if args.control_path:
            command += ['-S', args.control_path, '-o', 'BatchMode=yes']
        else:
            password = getpass.getpass('VPS SSH password: ')
            askpass = Path(directory) / 'askpass'
            askpass.write_text('#!/bin/sh\nprintf "%s\\n" "$TRAFFIC_OPS_DEPLOY_PASSWORD"\n')
            askpass.chmod(0o700)
            env.update(SSH_ASKPASS=str(askpass), SSH_ASKPASS_REQUIRE='force', TRAFFIC_OPS_DEPLOY_PASSWORD=password)
            command += ['-o', 'PreferredAuthentications=password,keyboard-interactive',
                        '-o', 'NumberOfPasswordPrompts=1', '-o', 'ControlMaster=auto',
                        '-o', 'ControlPersist=120', '-o', 'ControlPath=' + str(Path(directory) / 'control')]
        command += ['root@' + args.ipv4]
        def remote(source, data):
            process = subprocess.Popen(command + [shlex.join(['python3', '-u', '-c', source])], env=env,
                                       stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            process.stdin.write(json.dumps(data))
            process.stdin.close()
            result = None
            for line in process.stdout:
                if line.startswith('OPS_RESULT '):
                    result = json.loads(line[len('OPS_RESULT '):])
                else:
                    # No secrets are intentionally printed by either remote phase.
                    for value in (access['password'], password if not args.control_path else ''):
                        if value:
                            line = line.replace(value, '[redacted]')
                    print(line, end='', flush=True)
            if process.wait() or result is None:
                raise RuntimeError('OPERATIONS_DEPLOY_FAILED')
            return result
        prepared = remote(REMOTE_PREPARE, payload)
        print(json.dumps({'phase': 'prepared', 'credentials': str(access_path)}), flush=True)
        installed = pool_module.python(pool, args.gpu_worker, gpu_key_source(),
                                       json.dumps({'public_key': prepared['public_key'],
                                                   'state': pool['root'] + '/.workers/' + args.gpu_worker}).encode())
        assert json.loads(installed)['restricted_log_key_installed']
        print(json.dumps({'phase': 'gpu_read_only_key_installed'}), flush=True)
        proof = remote(REMOTE_APPLY, {'domain': args.domain, 'access': access})
    output = ROOT / 'data/deploy/operations-domain/verification.json'
    output.parent.mkdir(parents=True, exist_ok=True)
    proof['operator_completed_at'] = datetime.now(timezone.utc).isoformat()
    output.write_text(json.dumps(proof, indent=2) + '\n')
    print(json.dumps(proof, indent=2))


if __name__ == '__main__':
    main()
