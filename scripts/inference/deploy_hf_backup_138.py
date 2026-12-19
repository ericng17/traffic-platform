"""Install/status the separate direct-HF backup supervisor. No inference controls."""

import argparse
import base64
import concurrent.futures
import hashlib
import json
from pathlib import Path

import runpod_138_ops as ops

ROOT = Path(__file__).resolve().parents[2]
REMOTE_HELPER = '/workspace/traffic-platform-138/incoming/hf_direct_backup_138.py'
CONFIG_ROOT = '/root/.config/traffic138-backup'

INSTALL = r'''
import base64,hashlib,json,os,shlex,signal,subprocess,sys,time
from pathlib import Path
payload=json.load(sys.stdin)
index=payload['shard'];config=payload['config'];root=Path('/root/.config/traffic138-backup')
helper=Path('/workspace/traffic-platform-138/incoming/hf_direct_backup_138.py')
session=f'traffic138-hf-backup{index}'
if root.is_symlink():raise ValueError('UNSAFE_BACKUP_CONFIG_DIRECTORY')
root.mkdir(parents=True,exist_ok=True,mode=0o700);root.chmod(0o700)
active=subprocess.run(['tmux','has-session','-t',session],capture_output=True).returncode==0
source=base64.b64decode(payload['script'])
if hashlib.sha256(source).hexdigest()!=payload['sha256']:raise ValueError('BACKUP_PACKAGE_CHECKSUM')
config_path=root/f'shard-{index:02d}.json'
try:old_config=json.loads(config_path.read_text())
except (OSError,ValueError):old_config=None
if active and (not helper.is_file() or hashlib.sha256(helper.read_bytes()).hexdigest()!=payload['sha256'] or old_config!=config):
 state=Path('/workspace/traffic-138-results/.hf-backup')/f'shard-{index:02d}'
 supervisor=json.loads((state/'supervisor.json').read_text());pid=int(supervisor['pid'])
 command=Path(f'/proc/{pid}/cmdline').read_bytes()
 if b'hf_direct_backup_138.py' not in command or b'watch' not in command or str(root/f'shard-{index:02d}.json').encode() not in command:
  raise ValueError('BACKUP_SUPERVISOR_OWNERSHIP_MISMATCH')
 os.kill(pid,signal.SIGTERM)
 deadline=time.monotonic()+35
 while time.monotonic()<deadline:
  if subprocess.run(['tmux','has-session','-t',session],capture_output=True).returncode!=0:break
  time.sleep(.25)
 else:raise ValueError('BACKUP_SUPERVISOR_DID_NOT_STOP')
 active=False
def write(path,data):
 if path.is_symlink():raise ValueError('UNSAFE_BACKUP_CONFIG_FILE')
 temporary=path.with_name(path.name+f'.{os.getpid()}.partial')
 with temporary.open('wb') as target:
  target.write(data);target.flush();os.fsync(target.fileno())
 temporary.chmod(0o600);temporary.replace(path)
write(root/'hf-token',payload.pop('token').encode())
write(helper,source)
for name,target,executable in [('crypto_module',helper.parent/'backup_bundle_138.py',False),
                               ('age_binary',root/'age',True),('public_recipients',root/'recipients.txt',False)]:
 data=base64.b64decode(payload[name]);expected=payload[name+'_sha256']
 if hashlib.sha256(data).hexdigest()!=expected:raise ValueError('BACKUP_SUPPORT_PACKAGE_CHECKSUM')
 write(target,data)
 if executable:target.chmod(0o700)
path=root/f'shard-{index:02d}.json';write(path,(json.dumps(config,indent=2)+'\n').encode())
before=subprocess.run(['nvidia-smi','--query-compute-apps=pid,process_name','--format=csv,noheader'],capture_output=True,text=True,check=True).stdout.strip()
if not active:
 command='nice -n 10 '+shlex.quote('/workspace/traffic-platform-138/.venv/bin/python')+' -u '+shlex.quote(str(helper))+' watch --config '+shlex.quote(str(path))
 shell='while true; do '+command+'; result=$?; if [ "$result" -eq 0 ]; then exit 0; fi; sleep 10; done'
 subprocess.run(['tmux','new-session','-d','-s',session,shell],check=True)
after=subprocess.run(['nvidia-smi','--query-compute-apps=pid,process_name','--format=csv,noheader'],capture_output=True,text=True,check=True).stdout.strip()
print(json.dumps({'shard':index,'backup_session':session,'started':not active,'script_sha256':payload['sha256'],'age_binary_sha256':payload['age_binary_sha256'],'crypto_module_sha256':payload['crypto_module_sha256'],'recipient_sha256':payload['public_recipients_sha256'],'inference_processes_before':before,'inference_processes_after':after,'inference_pids_unchanged':before==after,'config':str(path),'destination':config['destination']}))
'''

STATUS = r'''
import json,os,subprocess,time,sqlite3,shutil
from pathlib import Path
index=SHARD
state=Path('/workspace/traffic-138-results/.hf-backup')/f'shard-{index:02d}'
result={'shard':index,'checked_at':time.time()}
result['free_disk_bytes']=shutil.disk_usage(state.parent.parent).free
result['backup_stage_exists']=(state/'stage').exists()
result['sealed_payload_exists']=(state/'sealed').exists()
for name in ['supervisor','status','last-success']:
 p=state/(name+'.json')
 try:result[name]=json.loads(p.read_text())
 except (OSError,ValueError):result[name]=None
supervisor=result['supervisor'] or {}
try:
 command=Path(f"/proc/{int(supervisor['pid'])}/cmdline").read_bytes()
 result['backup_process_running']=b'hf_direct_backup_138.py' in command and b'watch' in command
except (OSError,ValueError,TypeError,KeyError):result['backup_process_running']=False
result['supervisor_fresh']=time.time()-supervisor.get('heartbeat_at',0)<120
source=Path('/workspace/traffic-138-results')/f'shard-{index:02d}'/'checkpoint.sqlite'
with sqlite3.connect(source.as_uri()+'?mode=ro',uri=True,timeout=5) as db:
 result['current_committed_rows']=db.execute('SELECT COALESCE(SUM(rows),0) FROM outputs').fetchone()[0]
result['inference_session_running']=subprocess.run(['tmux','has-session','-t',f'traffic138-shard{index}'],capture_output=True).returncode==0
result['gpu_processes']=subprocess.run(['nvidia-smi','--query-compute-apps=pid,process_name','--format=csv,noheader'],capture_output=True,text=True,timeout=10).stdout.strip()
print(json.dumps(result))
'''


def deploy(index, interval):
    from huggingface_hub import get_token
    script = (ROOT / 'src/traffic_platform/inference_backup.py').read_bytes()
    token = get_token()
    if not token:
        raise ValueError('HF_WRITE_TOKEN_REQUIRED')
    config = {'schema_version': 1, 'workdir': '/workspace/traffic-138-results',
              'project_root': '/workspace/traffic-platform-138', 'shard': index,
              'token_file': CONFIG_ROOT + '/hf-token',
              'repository': 'ericng17/traffic-yolov8-138cam-inference',
              'destination': 'encrypted_bucket',
              'backup_bucket_uri': 'hf://buckets/ericng17/traffic-platform-backups',
              'age_binary': CONFIG_ROOT + '/age', 'recipients_file': CONFIG_ROOT + '/recipients.txt',
              'interval_seconds': interval, 'cycle_timeout_seconds': 1800,
              'reserve_bytes': 2 * 1024**3, 'verify_workers': 4}
    payload = {'shard': index, 'script': base64.b64encode(script).decode(),
               'sha256': hashlib.sha256(script).hexdigest(), 'config': config, 'token': token}
    for name, path in [('crypto_module', ROOT / 'src/traffic_platform/backup_bundle.py'),
                       ('age_binary', ROOT / '.tools/age-v1.4.0/age/age'),
                       ('public_recipients', ROOT / '.secrets/backup-age/recipients.txt')]:
        content = path.read_bytes()
        payload[name] = base64.b64encode(content).decode()
        payload[name + '_sha256'] = hashlib.sha256(content).hexdigest()
    import shlex
    raw = ops.ssh(index, 'python3 -c ' + shlex.quote(INSTALL), input=json.dumps(payload).encode(),
                  capture=True, timeout=45)
    return json.loads(raw)


def status(index):
    return json.loads(ops.py(index, STATUS.replace('index=SHARD', f'index={index}'), capture=True, timeout=35))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['deploy', 'status'])
    parser.add_argument('--shard', type=int, choices=[0, 1])
    parser.add_argument('--interval-seconds', type=int, default=3600)
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    indices = [args.shard] if args.shard is not None else [0, 1]
    operation = (lambda i: deploy(i, args.interval_seconds)) if args.command == 'deploy' else status
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(operation, indices))
    body = json.dumps(results, indent=2) + '\n'
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(body)
    print(body)


if __name__ == '__main__':
    main()
