#!/usr/bin/env python3
"""Run an isolated bounded forecast benchmark beside production, without GPU access."""

import argparse
import base64
import getpass
import io
import json
import os
from pathlib import Path
import shlex
import subprocess
import tarfile
import tempfile

REMOTE = r'''
import base64,datetime,json,os,pathlib,shutil,subprocess,sys,tarfile,threading,time,uuid
from urllib.parse import urlsplit,urlunsplit
payload=json.load(sys.stdin)
root=pathlib.Path('/opt/traffic-platform')
for name,source in payload['modules'].items():
 if name not in ('forecast_benchmark.py','forecast_evaluation.py'):raise RuntimeError('UPLOAD_PATH_GUARD')
 (root/'src/traffic_platform'/name).write_text(source)
mem={line.split(':')[0]:int(line.split()[1])*1024 for line in pathlib.Path('/proc/meminfo').read_text().splitlines()}
if mem['MemAvailable']<550*1024**2 or shutil.disk_usage(root).free<1024**3:raise RuntimeError('BENCHMARK_HOST_RESOURCE_GUARD')
info=json.loads(subprocess.check_output(['docker','inspect','traffic-platform-api-1'],text=True))[0]
env=dict(v.split('=',1) for v in info['Config']['Env'] if '=' in v)
forecast=json.loads(subprocess.check_output(['docker','inspect','traffic-platform-forecast-1'],text=True))[0]
u=urlsplit(env['DATABASE_URL'])
port=subprocess.check_output(['docker','port','traffic-platform-postgres-1','5432/tcp'],text=True).splitlines()[0].rsplit(':',1)[1]
env['DATABASE_URL']=urlunsplit(u._replace(netloc=u.netloc.rsplit('@',1)[0]+'@127.0.0.1:'+port))
job=root/'data/validation'/('forecast-assessment-'+datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%SZ')+'-'+uuid.uuid4().hex[:8])
job.mkdir(parents=True)
name='traffic-forecast-assessment-'+uuid.uuid4().hex[:12]
command=['docker','run','--rm','--name',name,'--entrypoint','python','--network','host','--cpus','1','--memory','640m',
 '--memory-swap','640m','--pids-limit','128','--env','DATABASE_URL','--env','API_TOKEN',
 '--env','PYTHONPATH=/audit-src','--env','OMP_NUM_THREADS=1','--env','MKL_NUM_THREADS=1',
 '--env','OPENBLAS_NUM_THREADS=1','--mount',f'type=bind,src={root}/src,dst=/audit-src,readonly',
 '--mount',f'type=bind,src={root}/artifacts,dst=/artifacts,readonly',
 '--mount',f'type=bind,src={job},dst=/assessment',forecast['Config']['Image'],
 '-u','-m','traffic_platform.forecast_benchmark','--output','/assessment/measurements']
context={'started_at':datetime.datetime.now(datetime.timezone.utc).isoformat(),'host_cpus':os.cpu_count(),
 'host_mem_total_bytes':mem['MemTotal'],'host_available_bytes_before':mem['MemAvailable'],
 'disk_free_bytes_before':shutil.disk_usage(root).free,'container_limits':{'cpus':1,'memory_mib':640},
 'image':forecast['Config']['Image'],'image_id':forecast['Image'],
 'production_forecast_threads':next((v.split('=',1)[1] for v in forecast['Config']['Env'] if v.startswith('FORECAST_THREADS=')),None),
 'protocol':'Production continues running; benchmark CPU and memory are capped; no GPU device or worker command used.'}
(job/'host-context.json').write_text(json.dumps(context,indent=2)+'\n')
print(json.dumps({'phase':'started','job':str(job),'container':name,'host':context}),flush=True)
stop=threading.Event()
def sample():
 with (job/'host-resource-samples.jsonl').open('w') as stream:
  while not stop.is_set():
   item={'at':datetime.datetime.now(datetime.timezone.utc).isoformat(),
    'meminfo':pathlib.Path('/proc/meminfo').read_text(),'loadavg':os.getloadavg(),
    'proc_stat':pathlib.Path('/proc/stat').read_text().splitlines()[0],
    'free_disk_bytes':shutil.disk_usage(root).free}
   try:
    stats=subprocess.check_output(['docker','stats','--no-stream','--format','{{json .}}',
     'traffic-platform-forecast-1','traffic-platform-api-1','traffic-platform-postgres-1',name],text=True,stderr=subprocess.DEVNULL,timeout=15)
    item['containers']=[json.loads(line) for line in stats.splitlines()]
   except Exception as exc:item['stats_error']=type(exc).__name__
   stream.write(json.dumps(item)+'\n');stream.flush();stop.wait(5)
worker=threading.Thread(target=sample,daemon=True);worker.start()
try:
 with (job/'benchmark.log').open('w') as log:
  process=subprocess.Popen(command,env=dict(os.environ,**env),stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
  for line in process.stdout:log.write(line);log.flush();print(line,end='',flush=True)
  result=process.wait()
finally:stop.set();worker.join(timeout=20)
if result:raise RuntimeError('BENCHMARK_CONTAINER_FAILED_'+str(result)+'_SEE_'+str(job))
archive=job/'operator-results.tar.gz'
with tarfile.open(archive,'w:gz') as tar:
 for path in job.rglob('*'):
  if path.is_file() and path!=archive and 'service-inputs' not in path.parts and not path.name.endswith('-snapshot.jsonl.gz'):
   tar.add(path,arcname=path.relative_to(job))
print('ASSESSMENT_RESULTS:'+base64.b64encode(archive.read_bytes()).decode(),flush=True)
print(json.dumps({'phase':'done','remote_job':str(job)}),flush=True)
'''


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True)
    parser.add_argument('--host', default='root@103.238.234.214')
    parser.add_argument('--port', default='6418')
    args = parser.parse_args()
    target = Path(args.output)
    target.mkdir(parents=True, exist_ok=True)
    modules = {name: (Path('src/traffic_platform') / name).read_text()
               for name in ('forecast_benchmark.py', 'forecast_evaluation.py')}
    password = getpass.getpass('VPS SSH password: ')
    with tempfile.TemporaryDirectory(prefix='traffic-assessment-') as folder:
        askpass = Path(folder) / 'askpass'
        askpass.write_text('#!/bin/sh\nprintf "%s\\n" "$TRAFFIC_ASSESSMENT_PASSWORD"\n')
        askpass.chmod(0o700)
        env = dict(os.environ, SSH_ASKPASS=str(askpass), SSH_ASKPASS_REQUIRE='force',
                   TRAFFIC_ASSESSMENT_PASSWORD=password)
        command = ['ssh', '-F', '/dev/null', '-o', 'StrictHostKeyChecking=yes', '-o', 'ConnectTimeout=10',
                   '-o', 'ServerAliveInterval=30', '-o', 'PreferredAuthentications=password,keyboard-interactive',
                   '-o', 'NumberOfPasswordPrompts=1', '-p', args.port, args.host,
                   shlex.join(['python3', '-c', REMOTE])]
        process = subprocess.Popen(command, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                   stderr=subprocess.STDOUT, text=True)
        process.stdin.write(json.dumps({'modules': modules}))
        process.stdin.close()
        with (target / 'operator-run.log').open('w') as log:
            for line in process.stdout:
                if line.startswith('ASSESSMENT_RESULTS:'):
                    raw = base64.b64decode(line.split(':', 1)[1])
                    with tarfile.open(fileobj=io.BytesIO(raw), mode='r:gz') as archive:
                        archive.extractall(target / 'vps', filter='data')
                else:
                    print(line, end='', flush=True)
                    log.write(line)
                    log.flush()
        if process.wait():
            raise SystemExit(process.returncode)


if __name__ == '__main__':
    main()
