import argparse,subprocess,shlex,json,hashlib,importlib.util,time,sys,base64
from pathlib import Path
ROOT=Path('/home/eric/personal/traffic-platform');STAGE=ROOT/'data/deploy/inference138-gpu-v3-20261218';REPORT=STAGE/'reports';REPORT.mkdir(exist_ok=True)
spec=importlib.util.spec_from_file_location('ops',ROOT/'scripts/inference/runpod_138_ops.py');ops=importlib.util.module_from_spec(spec);spec.loader.exec_module(ops)
def ssh(i,cmd,input=None,timeout=600):
 host,port=ops.HOSTS[i];args=['ssh','-F','/dev/null','-i','/home/eric/.ssh/id_ed25519','-p',str(port),'-o','BatchMode=yes','-o','ConnectTimeout=15','-o','ServerAliveInterval=15','-o','ServerAliveCountMax=4','-o','StrictHostKeyChecking=yes','-o',f'UserKnownHostsFile={ops.BASE}/gpu{i}-known_hosts','-o','ControlMaster=auto','-o','ControlPersist=600','-o',f'ControlPath=/tmp/traffic138-gpu-v3-{i}',f'root@{host}',cmd]
 r=subprocess.run(args,input=input,capture_output=True,timeout=timeout)
 if r.returncode:raise RuntimeError((r.stderr.decode(errors='replace')+'\n'+r.stdout.decode(errors='replace'))[-5000:])
 return r.stdout
def py(i,code,**kw):return ssh(i,'python3 -c '+shlex.quote(code),**kw)
def run(i,file,extra='',timeout=600):
 raw=ssh(i,'cd /workspace/traffic-platform-138 && TRAFFIC_SHARD_INDEX='+str(i)+' OMP_NUM_THREADS=2 HF_HUB_DISABLE_PROGRESS_BARS=1 HF_XET_CHUNK_CACHE_SIZE_BYTES=0 HF_XET_SHARD_CACHE_SIZE_LIMIT=67108864 HF_HOME=/workspace/traffic-138-results/shard-'+str(i)+'/hf YOLO_CONFIG_DIR=/tmp/traffic138-v3-yolo '+extra+' .venv/bin/python -',input=Path(file).read_bytes(),timeout=timeout)
 value=json.loads(raw[raw.index(b'{'):]);return value
p=argparse.ArgumentParser();p.add_argument('action',choices=['stage','sample','parity','rollout','rollback','live']);p.add_argument('--shard',type=int,choices=[0,1],required=True);p.add_argument('--label',default='sample');p.add_argument('--seconds',type=int,default=120);p.add_argument('--batch',type=int,choices=[128,256],default=128);a=p.parse_args()
if a.action=='stage':
 raw=(STAGE/'bucket_prefetch.py').read_bytes();digest=hashlib.sha256(raw).hexdigest()
 code=f'''import sys,hashlib,json
from pathlib import Path
root=Path('/workspace/traffic-platform-138');p=root/'incoming/bucket_prefetch_v3.py';raw=sys.stdin.buffer.read();assert hashlib.sha256(raw).hexdigest()=={digest!r}
if p.exists():assert p.read_bytes()==raw,'DO_NOT_REPLACE_ACTIVE_DRIVER'
p.write_bytes(raw);m=json.loads((root/'deployment-manifest.json').read_text())
for n in ['src/traffic_platform/bucket_inference.py','src/traffic_platform/worker.py','src/traffic_platform/roi.py','src/traffic_platform/sources.py','config/inference-138.json','config/detector-138.json','config/cameras/roi-138.approved.json']:assert hashlib.sha256((root/n).read_bytes()).hexdigest()==m['files'][n],n
print(json.dumps({{'staged':str(p),'sha256':{digest!r},'core_unchanged':True}}))
'''
 print(py(a.shard,code,input=raw).decode())
elif a.action=='sample':
 v=run(a.shard,STAGE/'sample.py',extra='PROFILE_SECONDS='+str(a.seconds),timeout=a.seconds+120);(REPORT/f'{a.label}-{a.shard}.json').write_text(json.dumps(v,indent=2)+'\n');print(json.dumps({k:v[k] for k in ['shard','images_per_second','elapsed_seconds','processed_ok','mean_gpu_utilization','timestamp_utc']}))
elif a.action=='parity':
 v=run(a.shard,STAGE/'parity.py',timeout=600);(REPORT/f'parity-{a.shard}.json').write_text(json.dumps(v,indent=2)+'\n');print(json.dumps(v))
elif a.action in ('rollout','rollback'):
 code=(STAGE/'rollout.py').read_text().replace('SHARD_INDEX',str(a.shard)).replace('TRANSPORT_SETTING',str(a.batch)).replace('ROLLBACK_SETTING',repr(a.action=='rollback'))
 raw=py(a.shard,code,timeout=180);(REPORT/f'{a.action}-{a.shard}-{int(time.time())}.json').write_bytes(raw);print(raw.decode())
elif a.action=='live':
 code=f'''import json,time,sqlite3,subprocess
from pathlib import Path
p=Path('/workspace/traffic-138-results')/'shard-{a.shard:02d}';db=sqlite3.connect('file:'+str(p/'checkpoint.sqlite')+'?mode=ro',uri=True)
r={{'shard':{a.shard},'timestamp':time.time(),'counts':dict(db.execute('select status,count(*) from images group by status')),'outputs':db.execute('select count(*),sum(rows) from outputs').fetchone(),'running':subprocess.run(['tmux','has-session','-t','traffic138-shard{a.shard}'],capture_output=True).returncode==0}}
for n in ['performance.json','execution-driver.json','detector-runtime.json']:
 v=json.loads((p/n).read_text());r[n]=v if n!='detector-runtime.json' else {{'detector_id':v['detector_id'],'gpu':v['gpu']}}
r['log_tail']=(p.parent/'worker-{a.shard}.log').read_text(errors='replace')[-1000:];print(json.dumps(r))
'''
 raw=py(a.shard,code,timeout=45);(REPORT/f'live-{a.shard}.json').write_bytes(raw);print(raw.decode())
