"""Deploy only the approved 138-camera inference bundle to the two user-provided GPUs."""
import argparse
import fcntl
import base64
import os
import re
import select
import hashlib
import io
import json
import shlex
import sqlite3
import subprocess
import sys
import tarfile
import time
from pathlib import Path

LOCAL=Path('/home/eric/personal/traffic-platform')
BASE=Path('/home/eric/personal/traffic-platform/data/deploy/inference138-runpod-20261216/deployment')
REMOTE='/workspace/traffic-platform-138'
WORK='/workspace/traffic-138-results'
BACKUP=LOCAL/'data/inference/138cam-v2'
HOSTS=[('213.173.110.201',35296),('213.173.99.24',26481)]
BASE.mkdir(exist_ok=True)


def ssh(index,command,input=None,capture=False,check=True,timeout=1800):
    host,port=HOSTS[index]
    args=['ssh','-F','/dev/null','-i','/home/eric/.ssh/id_ed25519','-p',str(port),
          '-o','BatchMode=yes','-o','ConnectTimeout=15','-o','ServerAliveInterval=15',
          '-o','ServerAliveCountMax=4','-o','StrictHostKeyChecking=yes',
          '-o',f'UserKnownHostsFile=/home/eric/personal/traffic-platform/data/deploy/inference138-runpod-20261216/deployment/gpu{index}-known_hosts',f'root@{host}',command]
    result=subprocess.run(args,input=input,stdout=subprocess.PIPE if capture else None,
                          stderr=subprocess.PIPE if capture else None,check=check,timeout=timeout)
    if capture and result.returncode:
        raise RuntimeError(result.stderr.decode(errors='replace')[-4000:])
    return result.stdout if capture else result.returncode


def py(index,source,capture=False,timeout=1800):
    return ssh(index,'python3 -c '+shlex.quote(source),capture=capture,timeout=timeout)


def gateway(command,payload=b'',timeout=600):
    args=['ssh','-F','/dev/null','-i','/home/eric/.ssh/id_ed25519','-p','22','-o','BatchMode=yes','-o','ConnectTimeout=12','-o','ServerAliveInterval=15','-o','StrictHostKeyChecking=yes','-o','UserKnownHostsFile=/home/eric/personal/traffic-platform/data/deploy/inference138-runpod-20261216/deployment/proxy-known_hosts','-tt','8j2govanus0wbz-644116b9@ssh.runpod.io']
    process=subprocess.Popen(args,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
    try:
        process.stdin.write(b"stty -echo -icanon min 1 time 0; unset HISTFILE; set +o history; printf '__TRAFFIC138_READY__\\n'\n")
        process.stdin.flush()
        deadline=time.monotonic()+30;initial=b''
        while time.monotonic()<deadline:
            if not select.select([process.stdout],[],[],1)[0]:continue
            chunk=os.read(process.stdout.fileno(),65536)
            if not chunk:raise RuntimeError('GATEWAY_EARLY_EXIT')
            initial+=chunk
            if b'__TRAFFIC138_READY__\r\n' in initial or b'__TRAFFIC138_READY__\n' in initial:break
        else:raise RuntimeError('GATEWAY_READY_TIMEOUT')
        wrapper='import base64,json,subprocess\n'
        wrapper+='r=subprocess.run('+repr(command)+',shell=True,input=base64.b64decode('+repr(base64.b64encode(payload).decode())+'),capture_output=True)\n'
        wrapper+='print("\\n__TRAFFIC138_RESULT__"+base64.b64encode(json.dumps({"code":r.returncode,"out":base64.b64encode(r.stdout).decode(),"err":base64.b64encode(r.stderr).decode()}).encode()).decode(),flush=True)\n'
        bootstrap='import sys,base64;exec(base64.b64decode("".join(iter(sys.stdin.readline,"__TRAFFIC138_CODE_END__\\n"))))'
        encoded=base64.b64encode(wrapper.encode())
        body=('python3 -c '+shlex.quote(bootstrap)+'\n').encode()+b'\n'.join(encoded[i:i+2000] for i in range(0,len(encoded),2000))+b'\n__TRAFFIC138_CODE_END__\n'
        process.stdin.write(body);process.stdin.flush()
        out=b'';deadline=time.monotonic()+timeout
        while time.monotonic()<deadline:
            if not select.select([process.stdout],[],[],1)[0]:continue
            chunk=os.read(process.stdout.fileno(),65536)
            if not chunk:raise RuntimeError('GATEWAY_EARLY_EXIT_AFTER_COMMAND')
            out+=chunk
            match=re.search(rb'__TRAFFIC138_RESULT__([A-Za-z0-9+/=]+)\r?\n',out)
            if match:
                result=json.loads(base64.b64decode(match.group(1)))
                if result['code']:raise RuntimeError(base64.b64decode(result['err']).decode(errors='replace')[-2000:])
                return base64.b64decode(result['out'])
        raise RuntimeError('GATEWAY_COMMAND_TIMEOUT')
    finally:
        process.kill();process.communicate(timeout=10)


def bundle(include_weights=True):
    paths=[p for p in (LOCAL/'src/traffic_platform').rglob('*.py') if '__pycache__' not in p.parts]
    paths += [LOCAL/p for p in ['pyproject.toml','uv.lock','config/inference-138.json',
              'config/detector-138.json','config/cameras/cohort-138.json','config/cameras/roi-138.approved.json',
              'artifacts/yolo/best_counting.pt','scripts/inference/run_bucket_worker.sh','docs/INFERENCE_138_RUNBOOK.md']]
    files={str(p.relative_to(LOCAL)):hashlib.sha256(p.read_bytes()).hexdigest() for p in paths}
    path=BASE/'source.tar.gz'
    with tarfile.open(path,'w:gz') as archive:
        for p in paths:
            if not include_weights and p.relative_to(LOCAL).as_posix()=='artifacts/yolo/best_counting.pt':continue
            archive.add(p,arcname=str(p.relative_to(LOCAL)),recursive=False)
        payload=json.dumps({'schema_version':1,'files':files},indent=2).encode()
        header=tarfile.TarInfo('deployment-manifest.json');header.size=len(payload)
        archive.addfile(header,io.BytesIO(payload))
    (BASE/'deployment-manifest.json').write_text(json.dumps({'files':files},indent=2)+'\n')
    return path


def upload(index,include_weights=True):
    path=bundle(include_weights=include_weights)
    code=f'''import sys,tarfile,hashlib,json
from pathlib import Path
root=Path({REMOTE!r});root.mkdir(parents=True,exist_ok=True)
with tarfile.open(fileobj=sys.stdin.buffer,mode='r|gz') as archive:
 for member in archive:
  target=(root/member.name).resolve()
  if not target.is_relative_to(root) or not member.isfile():raise ValueError('UNSAFE_BUNDLE')
  target.parent.mkdir(parents=True,exist_ok=True)
  raw=archive.extractfile(member).read();target.write_bytes(raw)
manifest=json.loads((root/'deployment-manifest.json').read_text())
for filename,expected in manifest['files'].items():
 if hashlib.sha256((root/filename).read_bytes()).hexdigest()!=expected:raise ValueError('DEPLOYMENT_HASH_MISMATCH')
print(json.dumps({{'uploaded_files':len(manifest['files']),'root':str(root)}}))
'''
    ssh(index,'python3 -c '+shlex.quote(code),input=path.read_bytes())


def install(index):
    command='cd '+shlex.quote(REMOTE)+' && UV_CACHE_DIR=/workspace/.cache/traffic138-uv uv sync --frozen --no-dev --extra gpu'
    ssh(index,command,timeout=1800)


def run_script(index,path):
    remote_path=REMOTE+'/incoming/'+Path(path).name
    content=Path(path).read_bytes()
    code=f'import sys;from pathlib import Path;p=Path({remote_path!r});p.parent.mkdir(parents=True,exist_ok=True);p.write_bytes(sys.stdin.buffer.read())'
    ssh(index,'python3 -c '+shlex.quote(code),input=content)
    command='cd '+shlex.quote(REMOTE)+' && TRAFFIC_SHARD_INDEX='+str(index)+' HF_HUB_DISABLE_PROGRESS_BARS=1 HF_XET_CHUNK_CACHE_SIZE_BYTES=0 HF_XET_SHARD_CACHE_SIZE_LIMIT=67108864 OMP_NUM_THREADS=2 '+shlex.quote(REMOTE+'/.venv/bin/python')+' '+shlex.quote(remote_path)
    ssh(index,command,timeout=1800)


def launch(index):
    code=f'''import subprocess,json,os
from pathlib import Path
root=Path({REMOTE!r});work=Path({WORK!r});work.mkdir(parents=True,exist_ok=True)
session='traffic138-shard{index}'
exists=subprocess.run(['tmux','has-session','-t',session],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL).returncode==0
if exists:raise RuntimeError('SHARD_SESSION_ALREADY_RUNNING')
log=work/'worker-{index}.log'
command='cd '+str(root)+' && bash scripts/inference/run_bucket_worker.sh {index} 0 '+str(work)+' >> '+str(log)+' 2>&1'
subprocess.run(['tmux','new-session','-d','-s',session,command],check=True)
print(json.dumps({{'started':True,'session':session,'log':str(log)}}))
'''
    py(index,code)


def status(index):
    code=f'''import json,sqlite3,subprocess
from pathlib import Path
root=Path({WORK!r});folder=root/'shard-{index:02d}'
result={{'shard':{index},'sessions':subprocess.run(['tmux','ls'],capture_output=True,text=True).stdout,
 'gpu':subprocess.run(['nvidia-smi','--query-gpu=name,utilization.gpu,memory.used,memory.total','--format=csv,noheader'],capture_output=True,text=True).stdout.strip()}}
for name in ['status.json','detector-runtime.json','committed_outputs.json']:
 p=folder/name
 if p.exists():
  data=json.loads(p.read_text())
  result[name]={{'parts':len(data['parts']),'rows':sum(x['rows'] for x in data['parts'])}} if name=='committed_outputs.json' else data
db=folder/'checkpoint.sqlite'
if db.exists():
 conn=sqlite3.connect('file:'+str(db)+'?mode=ro',uri=True,timeout=10)
 result['live_counts']=dict(conn.execute('SELECT status,COUNT(*) FROM images GROUP BY status'))
 result['alerts']=conn.execute('SELECT path,code,detail FROM source_alerts LIMIT 5').fetchall()
 result['discovery_state']=dict(conn.execute('SELECT key,value FROM state'))
 conn.close()
log=root/'worker-{index}.log'
if log.exists():result['log_tail']=log.read_text(errors='replace')[-7000:]
print(json.dumps(result,indent=2))
'''
    raw=py(index,code,capture=True)
    (BASE/f'gpu-{index}-status.json').write_bytes(raw)
    value=json.loads(raw);summary={k:v for k,v in value.items() if k not in ('detector-runtime.json','log_tail')};runtime=value.get('detector-runtime.json',{});summary['detector_id']=runtime.get('detector_id');summary['torch']=runtime.get('identity',{}).get('torch');print(json.dumps(summary,indent=2))


def fetch(index):
    # SQLite backup creates a consistent snapshot while the worker continues to write.
    code=f'''import sqlite3,json,tarfile,io,sys
from pathlib import Path
root=Path({WORK!r})/'shard-{index:02d}';snap=root/'backup-snapshot.sqlite'
if not (root/'checkpoint.sqlite').exists():raise ValueError('NO_CHECKPOINT_YET')
src=sqlite3.connect('file:'+str(root/'checkpoint.sqlite')+'?mode=ro',uri=True,timeout=30)
dst=sqlite3.connect(snap);src.backup(dst,pages=1000);dst.close();src.close()
db=sqlite3.connect(snap)
parts=[dict(zip(['batch_id','path','sha256','rows'],r)) for r in db.execute('SELECT batch_id,path,sha256,rows FROM outputs ORDER BY batch_id')];db.close()
payload=json.dumps({{'schema_version':1,'parts':parts}},indent=2).encode()
with tarfile.open(fileobj=sys.stdout.buffer,mode='w|gz') as archive:
 archive.add(snap,arcname='checkpoint.sqlite',recursive=False)
 for part in parts:archive.add(root/part['path'],arcname=part['path'],recursive=False)
 for name in ['detector-runtime.json','status.json']:
  if (root/name).exists():archive.add(root/name,arcname=name,recursive=False)
 header=tarfile.TarInfo('committed_outputs.json');header.size=len(payload);archive.addfile(header,io.BytesIO(payload))
'''
    raw=py(index,code,capture=True,timeout=600)
    target=BACKUP/f'shard-{index:02d}'
    target.mkdir(parents=True,exist_ok=True)
    # Snapshot belongs to a backup-only workspace, never an active local runner.
    with tarfile.open(fileobj=io.BytesIO(raw),mode='r:gz') as archive:
        for member in archive:
            output=(target/member.name).resolve()
            if not output.is_relative_to(target) or not member.isfile():raise ValueError('UNSAFE_BACKUP_PATH')
            payload=archive.extractfile(member).read()
            output.parent.mkdir(parents=True,exist_ok=True)
            partial=output.with_suffix(output.suffix+'.partial');partial.write_bytes(payload);partial.replace(output)
    manifest=json.loads((target/'committed_outputs.json').read_text())
    for part in manifest['parts']:
        if hashlib.sha256((target/part['path']).read_bytes()).hexdigest()!=part['sha256']:raise ValueError('BACKUP_HASH_MISMATCH')
    report={'shard':index,'backup_verified':True,'rows':sum(p['rows'] for p in manifest['parts']),
            'parts':len(manifest['parts']),'timestamp_utc':time.strftime('%Y-%m-%dT%H:%M:%SZ',time.gmtime()),'root':str(target)}
    (target/'backup-check.json').write_text(json.dumps(report,indent=2)+'\n')
    print(json.dumps(report))


def peer_setup(index):
    assert index==1
    keydir=REMOTE+'/incoming/peer-transfer'
    raw=py(1,f'''import subprocess,json
from pathlib import Path
p=Path({keydir!r});p.mkdir(parents=True,exist_ok=True);p.chmod(0o700)
key=p/'id_ed25519'
if not key.exists():subprocess.run(['ssh-keygen','-q','-t','ed25519','-N','','-f',str(key),'-C','traffic138-read-only-peer'],check=True)
print(json.dumps({{'public_key':(p/'id_ed25519.pub').read_text().strip()}}))
''',capture=True)
    public=json.loads(raw)['public_key']
    assert public.startswith('ssh-ed25519 ') and '\n' not in public
    export_script="""import os,shutil,sys
allowed={'weights':'/workspace/traffic-platform-138/artifacts/yolo/best_counting.pt','runtime':'/workspace/traffic-platform-138/incoming/peer-runtime.tar.gz'}
choice=os.environ.get('SSH_ORIGINAL_COMMAND')
if choice not in allowed:raise SystemExit('Read-only transfer capability')
with open(allowed[choice],'rb') as source:shutil.copyfileobj(source,sys.stdout.buffer,1024*1024)
"""
    py(0,f'''from pathlib import Path
p=Path({REMOTE+'/incoming/peer-export.py'!r});p.parent.mkdir(parents=True,exist_ok=True);p.write_text({export_script!r})
key={public!r}
line='restrict,command="python3 /workspace/traffic-platform-138/incoming/peer-export.py" '+key
auth=Path('/root/.ssh/authorized_keys');old=auth.read_text()
if key not in old:auth.write_text(old.rstrip()+chr(10)+line+chr(10))
auth.chmod(0o600)
print('Installed a read-only, no-forwarding transfer capability')
''')
    known=Path('/home/eric/personal/traffic-platform/data/deploy/inference138-runpod-20261216/deployment/gpu0-known_hosts').read_text()
    py(1,f'''from pathlib import Path
p=Path({keydir+'/known_hosts'!r});p.write_text({known!r});p.chmod(0o600)
print('Pinned source host key; private peer key remains on GPU 1')
''')


def peer_probe(index):
    assert index==1
    code=f'''import subprocess,time,json
args=['ssh','-F','/dev/null','-i',{REMOTE+'/incoming/peer-transfer/id_ed25519'!r},'-p','14649','-o','BatchMode=yes','-o','ConnectTimeout=12','-o','StrictHostKeyChecking=yes','-o','UserKnownHostsFile='+{REMOTE+'/incoming/peer-transfer/known_hosts'!r},'root@213.173.98.71','weights']
start=time.perf_counter();p=subprocess.Popen(args,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
raw=p.stdout.read(1024*1024);duration=time.perf_counter()-start;p.terminate();p.communicate(timeout=15)
print(json.dumps({{'bytes':len(raw),'seconds':duration,'mib_per_second':len(raw)/2**20/duration}}))
'''
    py(1,code,timeout=60)


def peer_weights(index):
    assert index==1
    code=f'''import subprocess,time,json,hashlib,os
from pathlib import Path
# Cancel only this deployment's still-incomplete inbound archive receiver.
for proc in Path('/proc').iterdir():
 if not proc.name.isdigit() or int(proc.name)==os.getpid():continue
 try:
  cmd=(proc/'cmdline').read_bytes().decode(errors='replace')
  if 'UNSAFE_BUNDLE' in cmd and 'target.write_bytes(raw)' in cmd:os.kill(int(proc.name),15)
 except (OSError,ValueError):pass
target=Path({REMOTE+'/artifacts/yolo/best_counting.pt'!r});target.parent.mkdir(parents=True,exist_ok=True)
partial=target.with_suffix('.peer-partial')
args=['ssh','-F','/dev/null','-i',{REMOTE+'/incoming/peer-transfer/id_ed25519'!r},'-p','14649','-o','BatchMode=yes','-o','ConnectTimeout=12','-o','StrictHostKeyChecking=yes','-o','UserKnownHostsFile='+{REMOTE+'/incoming/peer-transfer/known_hosts'!r},'root@213.173.98.71','weights']
start=time.perf_counter()
with partial.open('wb') as output:subprocess.run(args,stdout=output,check=True,timeout=600)
sha=hashlib.sha256(partial.read_bytes()).hexdigest()
assert sha=='097a040cb0a61f0d5e6836a890640b63c15b833b43d756261b5a6ad7745c4412'
partial.replace(target)
print(json.dumps({{'weights_verified':True,'bytes':target.stat().st_size,'seconds':time.perf_counter()-start}}))
'''
    py(1,code,timeout=650)


def peer_runtime_build(index):
    assert index==1
    # Keep the package source and dependencies; no HF cache, SSH key, env file, checkpoint or image cache.
    code=f'''import subprocess,json,time
from pathlib import Path
root=Path({REMOTE!r});target=root/'incoming/peer-runtime.tar.gz'
start=time.perf_counter()
subprocess.run(['nice','-n','10','tar','-czf',str(target),'--exclude=__pycache__','--exclude=*.pyc','-C',str(root),'.venv'],check=True,timeout=900)
print(json.dumps({{'runtime_archive_bytes':target.stat().st_size,'seconds':time.perf_counter()-start}}))
'''
    py(0,code,timeout=950)


def peer_runtime(index):
    assert index==1
    code=f'''import subprocess,os,time,json
from pathlib import Path
root=Path({REMOTE!r})
for proc in Path('/proc').iterdir():
 if not proc.name.isdigit() or int(proc.name)==os.getpid():continue
 try:
  cmd=(proc/'cmdline').read_bytes().decode(errors='replace')
  if cmd.split(chr(0))[:2]==['uv','sync'] and (proc/'cwd').resolve()==root:os.kill(int(proc.name),15)
 except (OSError,ValueError):pass
args=['ssh','-F','/dev/null','-i',{REMOTE+'/incoming/peer-transfer/id_ed25519'!r},'-p','14649','-o','BatchMode=yes','-o','ConnectTimeout=12','-o','StrictHostKeyChecking=yes','-o','UserKnownHostsFile='+{REMOTE+'/incoming/peer-transfer/known_hosts'!r},'root@213.173.98.71','runtime']
archive=root/'incoming/runtime.peer.tar.gz';start=time.perf_counter()
with archive.open('wb') as output:subprocess.run(args,stdout=output,check=True,timeout=1200)
subprocess.run(['tar','-xzf',str(archive),'-C',str(root)],check=True,timeout=300)
subprocess.run([str(root/'.venv/bin/python'),'-c','import torch,ultralytics,pyarrow;assert torch.cuda.is_available();print(torch.__version__,torch.cuda.get_device_name(0))'],check=True)
print(json.dumps({{'runtime_transferred':True,'bytes':archive.stat().st_size,'seconds':time.perf_counter()-start}}))
'''
    py(1,code,timeout=1600)


def peer_cleanup(index):
    assert index==1
    public=json.loads(py(1,f"import json;from pathlib import Path;print(json.dumps({{'public_key':Path({REMOTE+'/incoming/peer-transfer/id_ed25519.pub'!r}).read_text().strip()}}))",capture=True))['public_key']
    py(0,f'''from pathlib import Path
p=Path('/root/.ssh/authorized_keys');key={public!r}
old=p.read_text().splitlines();p.write_text(chr(10).join(line for line in old if key not in line)+chr(10));p.chmod(0o600)
print('Removed temporary peer-transfer authorization')
''')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action',choices=['upload','install','run','launch','status','fetch','mirror','proxy-probe','gateway-probe','peer-setup','peer-probe','peer-weights','peer-runtime-build','peer-runtime','peer-cleanup','upload-code'])
    parser.add_argument('--shard',type=int,choices=[0,1])
    parser.add_argument('--script',type=Path)
    args=parser.parse_args()
    if args.action=='upload-code':
        upload(args.shard,include_weights=False)
        return
    if args.action=='gateway-probe':
        started=time.monotonic();data=os.urandom(1024*1024)
        command='python3 -c '+shlex.quote('import sys,hashlib,json;data=sys.stdin.buffer.read();print(json.dumps({"bytes":len(data),"sha256":hashlib.sha256(data).hexdigest()}))')
        raw=gateway(command,data,timeout=90)
        result=json.loads(raw);assert result['sha256']==hashlib.sha256(data).hexdigest();result['seconds_including_connect']=time.monotonic()-started;print(json.dumps(result))
        return
    if args.action=='proxy-probe':
        command=['ssh','-F','/dev/null','-i','/home/eric/.ssh/id_ed25519','-p','22','-o','BatchMode=yes','-o','ConnectTimeout=12','-o','StrictHostKeyChecking=accept-new','-o','UserKnownHostsFile=/home/eric/personal/traffic-platform/data/deploy/inference138-runpod-20261216/deployment/proxy-known_hosts','8j2govanus0wbz-644116b9@ssh.runpod.io','nvidia-smi --query-gpu=name --format=csv,noheader']
        subprocess.run(command,check=True,timeout=30)
        return
    if args.action=='mirror':
        BACKUP.mkdir(parents=True,exist_ok=True)
        lock=(BACKUP/'controller.lock').open('w')
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        (BACKUP/'controller.pid').write_text(str(os.getpid()))
        health={'pid':os.getpid(),'interval_seconds':600,'shards':{}}
        def heartbeat():
            health['updated_at_utc']=time.strftime('%Y-%m-%dT%H:%M:%SZ',time.gmtime())
            p=BACKUP/'controller-status.json'
            temporary=p.with_suffix('.partial');temporary.write_text(json.dumps(health,indent=2)+'\n');temporary.replace(p)
        while True:
            for index in [0,1]:
                state=health['shards'].setdefault(str(index),{})
                try:
                    state['stage']='fetch';heartbeat()
                    fetch(index)
                    state['stage']='hf-upload-and-verify';heartbeat()
                    subprocess.run([str(LOCAL/'.venv/bin/python'),str(Path(__file__).with_name('hf_backup_138.py')),'--shard',str(index)],check=True,timeout=1800)
                    state['last_verified_hf']=json.loads((BACKUP/f'shard-{index:02d}'/'hf-backup-check.json').read_text())
                    state['stage']='complete';state.pop('error',None)
                except Exception as error:
                    state['stage']='error';state['error']=str(error)
                    print(json.dumps({'backup_error_shard':index,'error':str(error)}),flush=True)
                heartbeat()
            sys.stdout.flush();time.sleep(600)
    if args.shard is None:parser.error('--shard is required')
    if args.action=='run':
        if args.script is None:parser.error('--script is required')
        run_script(args.shard,args.script)
    else:globals()[args.action.replace('-', '_')](args.shard)


if __name__=='__main__':main()
