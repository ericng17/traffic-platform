#!/usr/bin/env python3
"""Back up the drained GPU user's entire workspace/root to encrypted HF, without a local mirror."""

from datetime import datetime, timezone
import getpass
import importlib.util
import json
import os
from pathlib import Path
import shlex
import subprocess
import tempfile
import uuid

ROOT = Path(__file__).resolve().parents[2]

PREPARE = r'''
import json,pathlib,shutil,subprocess,sys
p=json.load(sys.stdin);root=pathlib.Path('/opt/traffic-platform');secret=root/'.secrets'
job=pathlib.Path('/var/lib/traffic-backup')/p['job'];job.mkdir(mode=0o700)
if shutil.disk_usage(job).free<10*1024**3:raise RuntimeError('GPU_ARCHIVE_REQUIRES_10_GIB_FREE')
key=secret/(p['job']+'-reader')
subprocess.run(['ssh-keygen','-q','-t','ed25519','-N','','-f',str(key),'-C',p['job']],check=True)
known=job/'known_hosts';known.write_text(p['known_hosts']);known.chmod(0o600)
config={'job':str(job),'key':str(key),'known_hosts':str(known),'gpu':p['gpu']}
(job/'config.json').write_text(json.dumps(config));(job/'config.json').chmod(0o600)
print('RESULT '+json.dumps({'public_key':key.with_suffix('.pub').read_text().strip(),'job':str(job)}))
'''

INSTALL_KEY = r'''
import json,pathlib,shlex,sys
p=json.load(sys.stdin);state=pathlib.Path('/workspace/traffic-platform-28/.workers/gpu-02/status.json')
status=json.loads(state.read_text())
if status.get('phase')!='stopped' or status.get('child_pid') is not None:raise RuntimeError('GPU_MUST_BE_DRAINED_BEFORE_BACKUP')
path=pathlib.Path('/root/.ssh/authorized_keys');old=path.read_text()
command=shlex.join(['tar','--format=pax','--numeric-owner','-I','gzip -1','-cf','-','-C','/','workspace','root'])
line='restrict,command="'+command.replace('\\','\\\\').replace('"','\\"')+'" '+' '.join(p['public_key'].split()[:2])+' '+p['job']
path.write_text(old.rstrip('\n')+'\n'+line+'\n');path.chmod(0o600)
print(json.dumps({'installed':True,'worker_drained':status.get('drained'),'roots':['/workspace','/root']}))
'''

SOURCE_MANIFEST = r'''
import datetime,hashlib,json,os,pathlib,stat,sys
records=[];special=[]
for root in (pathlib.Path('/workspace'),pathlib.Path('/root')):
 for folder,dirs,files in os.walk(root,followlinks=False):
  for name in dirs[:]:
   path=pathlib.Path(folder,name)
   if path.is_symlink():
    records.append({'path':path.as_posix().lstrip('/'),'kind':'symlink','target':os.readlink(path)});dirs.remove(name)
  for name in files:
   path=pathlib.Path(folder,name);s=path.lstat();relative=path.as_posix().lstrip('/')
   if stat.S_ISLNK(s.st_mode):records.append({'path':relative,'kind':'symlink','target':os.readlink(path)})
   elif stat.S_ISREG(s.st_mode):
    h=hashlib.sha256()
    with path.open('rb') as stream:
     for block in iter(lambda:stream.read(1024*1024),b''):h.update(block)
    end=path.stat()
    if (s.st_size,s.st_mtime_ns)!=(end.st_size,end.st_mtime_ns):raise RuntimeError('SOURCE_CHANGED_DURING_HASH '+relative)
    records.append({'path':relative,'kind':'file','bytes':s.st_size,'sha256':h.hexdigest()})
   else:special.append({'path':relative,'kind':'nonpersistent socket/fifo/device','mode':stat.S_IFMT(s.st_mode)})
print(json.dumps({'created_at':datetime.datetime.now(datetime.timezone.utc).isoformat(),'roots':['/workspace','/root'],
 'files':records,'special_files_not_copied':special,'python':sys.version,
 'regular_bytes':sum(r.get('bytes',0) for r in records),'regular_files':sum(r['kind']=='file' for r in records)}))
'''

CAPTURE = r'''
import datetime,hashlib,json,os,pathlib,shutil,subprocess,sys,tarfile,time
p=json.load(sys.stdin);job=pathlib.Path(p['job']);config=json.loads((job/'config.json').read_text())
source=job/'source';source.mkdir(mode=0o700)
manifest=p['manifest'];(source/'gpu-source-manifest.json').write_text(json.dumps(manifest,indent=2)+'\n')
gpu=config['gpu'];command=['ssh','-F','/dev/null','-i',config['key'],'-p',str(gpu['port']),
 '-o','BatchMode=yes','-o','IdentitiesOnly=yes','-o','StrictHostKeyChecking=yes',
 '-o','UserKnownHostsFile='+config['known_hosts'],'-o','ConnectTimeout=10',
 '-o','ServerAliveInterval=10','-o','ServerAliveCountMax=2',gpu['user']+'@'+gpu['host']]
archive=source/'gpu-user-files.tar.gz';partial=archive.with_suffix('.partial');digest=hashlib.sha256();received=0;reported=time.monotonic()
print(json.dumps({'phase':'gpu_direct_transfer_started','regular_source_bytes':manifest['regular_bytes'],'files':manifest['regular_files']}),flush=True)
with (job/'transfer.stderr').open('w') as error,partial.open('xb') as output:
 child=subprocess.Popen(command,stdout=subprocess.PIPE,stderr=error)
 try:
  while True:
   block=child.stdout.read(1024*1024)
   if not block:break
   output.write(block);digest.update(block);received+=len(block)
   if shutil.disk_usage(job).free<1024**3:raise RuntimeError('TRANSFER_DISK_RESERVE_REQUIRED')
   if time.monotonic()-reported>20:
    print(json.dumps({'phase':'gpu_direct_transfer','received_bytes':received}),flush=True);reported=time.monotonic()
  output.flush();os.fsync(output.fileno())
  if child.wait(timeout=30):raise RuntimeError('GPU_ARCHIVE_TRANSFER_FAILED')
 finally:
  if child.poll() is None:child.terminate();child.wait(timeout=20)
partial.rename(archive)
print(json.dumps({'phase':'gpu_archive_received','bytes':received,'sha256':digest.hexdigest()}),flush=True)
expected={r['path']:r for r in manifest['files']};seen=set();verified_bytes=0
with tarfile.open(archive,'r:gz') as tar:
 for member in tar:
  if member.isdir():continue
  name=member.name.rstrip('/');record=expected.get(name)
  if record is None:raise RuntimeError('UNEXPECTED_ARCHIVE_MEMBER '+name)
  if name in seen:raise RuntimeError('DUPLICATE_ARCHIVE_MEMBER')
  seen.add(name)
  if record['kind']=='symlink':
   if not member.issym() or member.linkname!=record['target']:raise RuntimeError('SYMLINK_MISMATCH')
  else:
   if not (member.isfile() or member.islnk()):raise RuntimeError('ARCHIVE_TYPE_MISMATCH')
   h=hashlib.sha256();size=0
   with tar.extractfile(member) as stream:
    for block in iter(lambda:stream.read(1024*1024),b''):h.update(block);size+=len(block)
   if h.hexdigest()!=record['sha256'] or size!=record['bytes']:raise RuntimeError('ARCHIVE_FILE_CHECKSUM_MISMATCH '+name)
   verified_bytes+=size
if seen!=set(expected):raise RuntimeError('ARCHIVE_MISSING_SOURCE_FILES')
proof={'state':'VERIFIED','roots':manifest['roots'],'regular_files':manifest['regular_files'],
 'regular_bytes':manifest['regular_bytes'],'verified_bytes':verified_bytes,'all_source_files_included':True,
 'archive_sha256':digest.hexdigest(),'archive_bytes':received,'special_files_not_copied':manifest['special_files_not_copied'],
 'verified_at':datetime.datetime.now(datetime.timezone.utc).isoformat()}
(source/'verification.json').write_text(json.dumps(proof,indent=2)+'\n')
print(json.dumps({'phase':'gpu_archive_all_file_checksums_verified','files':manifest['regular_files']}),flush=True)
root=pathlib.Path('/opt/traffic-platform');sys.path.insert(0,str(root/'src'))
from traffic_platform.backup_bundle import seal,save_json
from traffic_platform.backup_cli import load_config,upload_container
backup=load_config(root/'config/backup-hf.json')
for line in (root/'.secrets/hf-backup.env').read_text().splitlines():
 if line.startswith('HF_TOKEN='):os.environ['HF_TOKEN']=line.split('=',1)[1].strip().strip('"').strip("'")
seal(source,job/'sealed',backup['recipients_file'],backup['age_binary'],prefix='gpu28/shutdown/v1')
print(json.dumps({'phase':'gpu_archive_encrypted_upload_started'}),flush=True)
receipt=upload_container(backup,job/'sealed');assert receipt['state']=='COMMITTED'
save_json(job/'cloud-receipt.json',receipt)
target=root/'data/deploy/gpu28/shutdown';target.mkdir(parents=True,exist_ok=True)
save_json(target/'gpu-cloud-receipt.json',receipt);save_json(target/'gpu-backup-verification.json',proof)
print('RESULT '+json.dumps({'receipt':receipt,'verification':proof,'job':str(job)}),flush=True)
'''


def main():
    spec = importlib.util.spec_from_file_location('traffic_pool_backup', ROOT / 'scripts/ops/gpu_pool.py')
    pool = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(pool)
    config = pool.load(pool.DEFAULT_CONFIG)
    worker = config['workers']['gpu-02']
    job = 'gpu28-shutdown-' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '-' + uuid.uuid4().hex[:8]
    password = getpass.getpass('VPS SSH password: ')
    output = ROOT / 'data/deploy/gpu28/shutdown'
    output.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='traffic-gpu28-backup-') as folder:
        askpass = Path(folder) / 'askpass'
        askpass.write_text('#!/bin/sh\nprintf "%s\\n" "$TRAFFIC28_BACKUP_PASSWORD"\n')
        askpass.chmod(0o700)
        env = dict(os.environ, SSH_ASKPASS=str(askpass), SSH_ASKPASS_REQUIRE='force', TRAFFIC28_BACKUP_PASSWORD=password)
        base = ['ssh', '-F', '/dev/null', '-o', 'StrictHostKeyChecking=yes', '-o', 'ConnectTimeout=10',
                '-o', 'PreferredAuthentications=password,keyboard-interactive', '-o', 'NumberOfPasswordPrompts=1',
                '-o', 'ServerAliveInterval=20', '-o', 'ControlMaster=auto', '-o', 'ControlPersist=120',
                '-o', 'ControlPath=' + str(Path(folder) / 'control'), '-p', '6418', 'root@103.238.234.214']
        def remote(source, payload):
            process = subprocess.Popen(base + [shlex.join(['python3', '-u', '-c', source])], stdin=subprocess.PIPE,
                                       stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env)
            process.stdin.write(json.dumps(payload))
            process.stdin.close()
            result = None
            for line in process.stdout:
                if line.startswith('RESULT '):
                    result = json.loads(line[7:])
                else:
                    print(line.replace(password, '[redacted]'), end='', flush=True)
            if process.wait() or result is None:
                raise RuntimeError('GPU_SHUTDOWN_BACKUP_INCOMPLETE')
            return result
        ready = remote(PREPARE, {'job': job, 'gpu': {k: worker[k] for k in ('host', 'port', 'user')},
                                 'known_hosts': Path(config['known_hosts']).read_text()})
        json.loads(pool.python(config, 'gpu-02', INSTALL_KEY, json.dumps({'job': job, 'public_key': ready['public_key']}).encode()))
        print(json.dumps({'phase': 'hashing_entire_gpu_workspace_and_root', 'job': ready['job']}), flush=True)
        manifest = json.loads(pool.python(config, 'gpu-02', SOURCE_MANIFEST, timeout=600))
        result = remote(CAPTURE, {'job': ready['job'], 'manifest': manifest})
    (output / 'gpu-cloud-receipt.json').write_text(json.dumps(result['receipt'], indent=2) + '\n')
    (output / 'gpu-backup-verification.json').write_text(json.dumps(result['verification'], indent=2) + '\n')
    print(json.dumps({'phase': 'gpu_cloud_backup_committed', **result['receipt']}), flush=True)


if __name__ == '__main__':
    main()
