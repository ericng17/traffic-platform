import argparse,hashlib,importlib.util,json,shlex,time,subprocess,sys
from pathlib import Path

path=Path('/home/eric/personal/traffic-platform/scripts/inference/runpod_138_ops.py')
spec=importlib.util.spec_from_file_location('ops',path);ops=importlib.util.module_from_spec(spec);spec.loader.exec_module(ops)
def show_error(kind, error, traceback):
    if isinstance(error,subprocess.CalledProcessError):
        print('Remote command failed: '+(error.stderr or b'').decode(errors='replace')[-4000:],file=sys.stderr)
    else:
        print(kind.__name__+': '+str(error),file=sys.stderr)
sys.excepthook=show_error
def control_ssh(index,command,input=None,capture=False,check=True,timeout=1800):
    host,port=ops.HOSTS[index]
    args=['ssh','-F','/dev/null','-i','/home/eric/.ssh/id_ed25519','-p',str(port),
          '-o','BatchMode=yes','-o','ConnectTimeout=15','-o','ServerAliveInterval=15',
          '-o','ServerAliveCountMax=4','-o','StrictHostKeyChecking=yes',
          '-o',f'UserKnownHostsFile={ops.BASE}/gpu{index}-known_hosts',
          '-o','ControlMaster=auto','-o','ControlPersist=600',
          '-o',f'ControlPath=/tmp/traffic138-optimization-ssh-{index}',f'root@{host}',command]
    for attempt in range(2):
        result=subprocess.run(args,input=input,stdout=subprocess.PIPE if capture else None,
                              stderr=subprocess.PIPE,check=False,timeout=timeout)
        if result.returncode==255 and b'connect to host' in result.stderr and attempt==0:
            time.sleep(2);continue
        if result.returncode and check:
            raise RuntimeError(result.stderr.decode(errors='replace')[-4000:])
        return result.stdout if capture else result.returncode
ops.ssh=control_ssh
parser=argparse.ArgumentParser();parser.add_argument('action',choices=['stage','report','rollout','live']);parser.add_argument('--shard',type=int,required=True,choices=[0,1]);a=parser.parse_args()
folder=Path('/home/eric/personal/traffic-platform/data/validation/inference-138-performance-20261217');folder.mkdir(parents=True,exist_ok=True)
if a.action=='stage':
    local=Path('/home/eric/personal/traffic-platform/scripts/inference/bucket_prefetch.py')
    content=local.read_bytes();remote='/workspace/traffic-platform-138/incoming/bucket_prefetch.py'
    code=f'import sys,hashlib;from pathlib import Path;p=Path({remote!r});raw=sys.stdin.buffer.read();assert hashlib.sha256(raw).hexdigest()=={hashlib.sha256(content).hexdigest()!r};p.write_bytes(raw);print("Staged additive driver; original source remains unchanged")'
    ops.ssh(a.shard,'python3 -c '+shlex.quote(code),input=content,timeout=90)
elif a.action in ('report','live'):
    code=f'''import json,time,sqlite3,subprocess
from pathlib import Path
root=Path('/workspace/traffic-platform-138');work=Path('/workspace/traffic-138-results')/'shard-{a.shard:02d}'
report={{'shard':{a.shard},'timestamp':time.time()}}
for name in ['performance-profile-{a.shard}.json','transport-profile-{a.shard}.json','optimization-proof-{a.shard}.json']:
 p=root/'incoming'/name
 if p.exists():report[name]=json.loads(p.read_text())
if {a.action!r}=='live':
 for name in ['execution-driver.json','performance.json']:
  p=work/name
  if p.exists():report[name]=json.loads(p.read_text())
 db=sqlite3.connect('file:'+str(work/'checkpoint.sqlite')+'?mode=ro',uri=True)
 report['counts']=dict(db.execute('SELECT status,COUNT(*) FROM images GROUP BY status'));db.close()
 report['tmux_running']=subprocess.run(['tmux','has-session','-t','traffic138-shard{a.shard}'],capture_output=True).returncode==0
 report['log_tail']=(work.parent/'worker-{a.shard}.log').read_text(errors='replace')[-2000:]
print(json.dumps(report,indent=2))
'''
    raw=ops.py(a.shard,code,capture=True,timeout=45)
    (folder/f'{a.action}-shard-{a.shard}.json').write_bytes(raw)
    value=json.loads(raw)
    print(json.dumps({'shard':a.shard,'timestamp':value['timestamp'],'counts':value.get('counts'),
                      'running':value.get('tmux_running'),'execution_driver':value.get('execution-driver.json'),
                      'performance':value.get('performance.json'),
                      'log_tail':value.get('log_tail','')[-400:]},indent=2))
elif a.action=='rollout':
    code=f'''import json,os,signal,sqlite3,subprocess,time,hashlib,shlex
from pathlib import Path
index={a.shard};root=Path('/workspace/traffic-platform-138');work=Path('/workspace/traffic-138-results')
folder=work/f'shard-{{index:02d}}';driver=root/'incoming/bucket_prefetch.py'
proof=json.loads((root/'incoming'/f'optimization-proof-{{index}}.json').read_text())
assert proof['passed'] and proof['counts_match'] and proof['image_hash_and_pixels_match']
assert proof['end_to_end_images_per_second']>3
manifest=json.loads((root/'deployment-manifest.json').read_text())
for name in ['src/traffic_platform/bucket_inference.py','src/traffic_platform/worker.py','src/traffic_platform/roi.py','src/traffic_platform/sources.py','config/inference-138.json','config/detector-138.json','config/cameras/roi-138.approved.json']:
 assert hashlib.sha256((root/name).read_bytes()).hexdigest()==manifest['files'][name],name
sdk_check='import sys;sys.path.insert(0,"/workspace/traffic-platform-138/incoming");import bucket_prefetch as d;d.install_api_pacing();from huggingface_hub.utils._http import get_session;assert d.API_PACER in get_session().event_hooks["request"]'
sdk_result=subprocess.run([str(root/'.venv/bin/python'),'-c',sdk_check],capture_output=True,text=True)
if sdk_result.returncode:raise RuntimeError('SDK_PACING_PREFLIGHT_FAILED: '+sdk_result.stderr[-1000:])
def processes():
 found=[]
 for proc in Path('/proc').iterdir():
  if not proc.name.isdigit():continue
  try:
   argv=(proc/'cmdline').read_bytes().decode(errors='replace').split(chr(0))
   if '--shard-index' not in argv or '--workdir' not in argv or 'watch' not in argv:continue
   if argv[argv.index('--shard-index')+1]!=str(index) or argv[argv.index('--workdir')+1]!=str(work):continue
   if str(root/'incoming/bucket_prefetch_v3.py') in argv:raise RuntimeError('ACTIVE_DRIVER_V3_USE_GPU_PREFETCH_OPS')
   if 'traffic_platform.bucket_inference' in argv or str(driver) in argv:found.append(int(proc.name))
  except (OSError,ValueError,IndexError):pass
 return found
pids=processes()
assert len(pids)<=1,('MULTIPLE_OWNERS',pids)
src=sqlite3.connect('file:'+str(folder/'checkpoint.sqlite')+'?mode=ro',uri=True,timeout=30)
dst=sqlite3.connect(folder/'optimization-safety-checkpoint.sqlite');src.backup(dst);dst.close()
before=dict(src.execute('SELECT status,COUNT(*) FROM images GROUP BY status'));src.close()
for pid in pids:os.kill(pid,signal.SIGTERM)
deadline=time.monotonic()+50
while processes() and time.monotonic()<deadline:time.sleep(1)
if processes():raise RuntimeError('WAIT_FOR_GRACEFUL_STOP_NO_FORCED_KILL')
session=f'traffic138-shard{{index}}'
if subprocess.run(['tmux','has-session','-t',session],capture_output=True).returncode==0:
 raise RuntimeError('WAIT_FOR_OLD_TMUX_WINDOW_TO_EXIT')
env={{'CUDA_VISIBLE_DEVICES':'0','PYTHONUNBUFFERED':'1','HF_HUB_DISABLE_PROGRESS_BARS':'1',
 'HF_XET_CHUNK_CACHE_SIZE_BYTES':'0','HF_XET_SHARD_CACHE_SIZE_LIMIT':'67108864',
 'HF_HOME':str(work/f'shard-{{index}}/hf'),'OMP_NUM_THREADS':'2','YOLO_CONFIG_DIR':str(work/f'shard-{{index}}/ultralytics')}}
args=['env',*[key+'='+value for key,value in env.items()],str(root/'.venv/bin/python'),str(driver),'watch',
 '--config','config/inference-138.json','--shard-index',str(index),'--workdir',str(work),'--transport-batch','128']
command='cd '+shlex.quote(str(root))+' && '+shlex.join(args)+' >> '+shlex.quote(str(work/f'worker-{{index}}.log'))+' 2>&1'
subprocess.run(['tmux','new-session','-d','-s',session,command],check=True)
report={{'shard':index,'before_counts':before,'before_time':time.time(),'driver_sha256':hashlib.sha256(driver.read_bytes()).hexdigest(),'gpu_batch':16,'transport_batch':128,'restart':'graceful','original_source_unchanged':True}}
(folder/'optimization-rollout.json').write_text(json.dumps(report,indent=2))
print(json.dumps(report,indent=2))
'''
    raw=ops.py(a.shard,code,capture=True,timeout=120)
    (folder/f'rollout-shard-{a.shard}.json').write_bytes(raw)
    (folder/f'rollout-shard-{a.shard}-{int(time.time())}.json').write_bytes(raw)
    print(raw.decode())
