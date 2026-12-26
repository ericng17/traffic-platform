"""Deploy verified live 28-camera bundles and the dashboard on the existing CPU VPS."""

import argparse
import hashlib
import io
import json
from pathlib import Path
import shlex
import subprocess
import tarfile

ROOT = Path(__file__).resolve().parents[2]
RELEASE = 'live-28-20261220'

REMOTE = r'''
import hashlib,json,os,shutil,subprocess,sys,tarfile,tempfile,time
from pathlib import Path
from urllib.request import Request,urlopen

root=Path('/opt/traffic-platform');os.chdir(root)
def inspect(name):return json.loads(subprocess.check_output(['docker','inspect',name],text=True))[0]
before={name:inspect('traffic-platform-'+name+'-1') for name in ('forecast','api')}
folder=root/'data/deploy/live-forecast-20261220';folder.mkdir(parents=True,exist_ok=True)
rollback=folder/'rollback.json'
if not rollback.exists():
 rollback.write_text(json.dumps({name:{'image':data['Image'],'config_files':data['Config']['Labels']['com.docker.compose.project.config_files']} for name,data in before.items()},indent=2))
 rollback.chmod(0o600)
if shutil.disk_usage(root).free<1536*1024**2:raise ValueError('LIVE_DEPLOY_REQUIRES_1_5_GIB_FREE')
with tempfile.TemporaryDirectory(prefix='traffic-live-build-') as directory:
 context=Path(directory)
 with tarfile.open(fileobj=sys.stdin.buffer,mode='r|gz') as archive:
  for member in archive:
   target=(context/member.name).resolve()
   if not member.isfile() or not target.is_relative_to(context):raise ValueError('UNSAFE_LIVE_PACKAGE')
   target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(archive.extractfile(member).read())
 manifest=json.loads((context/'deploy-manifest.json').read_text())
 for name,checksum in manifest.items():
  path=context/name
  if hashlib.sha256(path.read_bytes()).hexdigest()!=checksum:raise ValueError('LIVE_PACKAGE_CHECKSUM_MISMATCH')
  target=root/name
  if name.startswith('artifacts/live-28-20261220/') and target.exists() and hashlib.sha256(target.read_bytes()).hexdigest()!=checksum:
   raise ValueError('IMMUTABLE_LIVE_BUNDLE_ALREADY_EXISTS')
  backup=folder/'before'/name
  if target.exists() and not backup.exists():backup.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(target,backup)
  target.parent.mkdir(parents=True,exist_ok=True);temporary=target.with_suffix(target.suffix+'.deploy-partial')
  shutil.copyfile(path,temporary);temporary.replace(target)
 (folder/'deploy-manifest.json').write_text(json.dumps(manifest,indent=2))
 for service,dockerfile,image in [('forecast','infra/Dockerfile.forecast-live','traffic-platform-forecast:live-28-20261220'),
                                  ('api','infra/Dockerfile.forecast-ui','traffic-platform-api:live-forecast-20261220')]:
  tag='traffic-platform-'+service+':live-base-20261220'
  subprocess.run(['docker','tag',before[service]['Image'],tag],check=True)
  subprocess.run(['docker','build','--network=none','--pull=false','--build-arg','BASE_IMAGE='+tag,
                  '-f',str(context/dockerfile),'-t',image,str(context)],check=True)
 print('Images built from the running VPS images; checking real bundles on CPU.',flush=True)
 check=r"""
import json,time,torch
from traffic_platform.bundles import Bundle
torch.set_num_threads(1)
reports=[]
for kind in ('stgcn','dcrnn','graphwavenet','mtgnn'):
 b=Bundle('/artifacts/live-28-20261220/'+kind)
 if b.manifest['fixture'] or not b.manifest.get('binding'):raise ValueError('REAL_BOUND_BUNDLE_REQUIRED')
 for name in ('detector-compatibility.json','preprocessing-parity.json'):
  if not json.loads((b.directory/name).read_text())['passed']:raise ValueError('BINDING_PROOF_FAILED')
 began=time.monotonic();counts,sha,tensor=b.predict(b.bootstrap['window'],b.bootstrap['quality'],origin=b.bootstrap['clock'])
 if counts.shape!=(60,28,4):raise ValueError('LIVE_OUTPUT_SHAPE_MISMATCH')
 reports.append({'kind':kind,'seconds':time.monotonic()-began,'model_id':b.manifest['model_id'],'detector_id':b.manifest['detector_id']})
print(json.dumps(reports))
"""
 cpu=subprocess.check_output(['docker','run','--rm','--network','none','--memory','512m','--cpus','1',
       '-v',str(root/'artifacts')+':/artifacts:ro','--entrypoint','python',
       'traffic-platform-forecast:live-28-20261220','-c',check],text=True,timeout=120)
 (folder/'cpu-preflight.json').write_text(cpu)
 print('CPU_PREFLIGHT '+cpu.strip(),flush=True)
files=before['api']['Config']['Labels']['com.docker.compose.project.config_files'].split(',')
overlay=str(root/'infra/compose.forecast-live.yaml')
files=[name for name in files if name!=overlay]+[overlay]
compose=['docker','compose','-p','traffic-platform','--env-file','.env']
for filename in files:compose+=['-f',filename]
compose+=['--profile','forecast']
env=dict(os.environ,GRAFANA_ADMIN_PASSWORD='unused-by-this-deployment')
subprocess.run(compose+['config','--quiet'],check=True,env=env)
print('Starting only the forecast and API services.',flush=True)
subprocess.run(compose+['up','-d','--no-deps','--no-build','forecast','api'],check=True,env=env)
settings=dict(line.split('=',1) for line in before['api']['Config']['Env'] if '=' in line)
headers={'Authorization':'Bearer '+settings['API_TOKEN']}
base='http://127.0.0.1:28000'
expected={kind:json.loads((root/'artifacts/live-28-20261220'/kind/'bundle.json').read_text()) for kind in ('stgcn','dcrnn','graphwavenet','mtgnn')}
deadline=time.monotonic()+180;last_error=None
while True:
 try:
  with urlopen(base+'/health/ready',timeout=5) as response:assert json.load(response)['status']=='ok'
  with urlopen(Request(base+'/dashboard/data',headers=headers),timeout=15) as response:data=json.load(response)
  models={m['kind']:m for m in data['models']}
  assert set(models)==set(expected),'WAITING_FOR_ALL_LIVE_MODELS'
  assert all(models[k]['model_id']==m['model_id'] for k,m in expected.items()),'WAITING_FOR_LIVE_BINDINGS'
  assert data['state']=='available','WAITING_FOR_FRESH_ORIGIN'
  proofs=[]
  for kind,model in models.items():
   with urlopen(Request(base+'/forecasts/latest?deployment_id='+model['deployment_id'],headers=headers),timeout=15) as response:r=json.load(response)
   assert not r['fixture'] and not r['stale'] and r['detector_id']==expected[kind]['detector_id']
   assert len(r['counts'])==60 and all(len(row)==28 and all(len(c)==4 for c in row) for row in r['counts'])
   proofs.append({k:r[k] for k in ('model_kind','deployment_id','model_id','detector_id','origin','origin_utc','data_age_seconds','input_sha256','quality')})
  break
 except Exception as error:
  last_error=type(error).__name__+': '+str(error)[:200]
  if time.monotonic()>=deadline:raise RuntimeError('LIVE_FORECAST_NOT_READY: '+last_error)
  time.sleep(5)
proof={'deployed':True,'checked_at':time.time(),'dashboard_state':data['state'],'cameras':len(data['cameras']),
       'models':proofs,'cpu_preflight':json.loads(cpu),'scope':'Fresh hot Spark minute features; Gold durability published separately.'}
(folder/'production-first.json').write_text(json.dumps(proof,indent=2))
print('DEPLOY_PROOF_JSON '+json.dumps(proof),flush=True)
'''


def package():
    paths = [path for path in (ROOT / 'src/traffic_platform').rglob('*')
             if path.is_file() and path.suffix in ('.py', '.js', '.html', '.css', '.txt')]
    paths += [ROOT / name for name in ('infra/Dockerfile.forecast-live', 'infra/Dockerfile.forecast-ui',
              'infra/compose.forecast-live.yaml', 'config/cameras/cohort-28.json', 'scripts/ops/deploy_live_forecast.py')]
    for kind in ('stgcn', 'dcrnn', 'graphwavenet', 'mtgnn'):
        root = ROOT / 'artifacts' / RELEASE / kind
        m = json.loads((root / 'bundle.json').read_text())
        if m['fixture'] or not m.get('binding'):
            raise ValueError('DEPLOY_REQUIRES_REAL_BOUND_BUNDLES')
        for name, checksum in m['files'].items():
            if Path(name).name != name or hashlib.sha256((root / name).read_bytes()).hexdigest() != checksum:
                raise ValueError('DEPLOY_BUNDLE_CHECKSUM_MISMATCH')
        paths += [root / 'bundle.json', *(root / name for name in m['files'])]
    manifest = {str(path.relative_to(ROOT)): hashlib.sha256(path.read_bytes()).hexdigest() for path in paths}
    output = io.BytesIO()
    with tarfile.open(fileobj=output, mode='w:gz') as archive:
        for path in paths:
            archive.add(path, arcname=str(path.relative_to(ROOT)), recursive=False)
        value = json.dumps(manifest).encode()
        info = tarfile.TarInfo('deploy-manifest.json')
        info.size = len(value)
        archive.addfile(info, io.BytesIO(value))
    return output.getvalue()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--target', default='root@103.238.234.214')
    parser.add_argument('--port', type=int, default=6418)
    parser.add_argument('--control-path', default='/tmp/traffic-gpu28-vps.sock')
    args = parser.parse_args()
    command = ['ssh', '-F', '/dev/null', '-S', args.control_path, '-o', 'BatchMode=yes',
               '-o', 'StrictHostKeyChecking=yes', '-o', 'ConnectTimeout=10', '-p', str(args.port), args.target,
               shlex.join(['python3', '-u', '-c', REMOTE])]
    subprocess.run(command, input=package(), timeout=600, check=True)


if __name__ == '__main__':
    main()
