"""Bound operations for user-provided MTGNN RunPod; no credentials in logs."""
import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import select
import shlex
import subprocess
import time

POD='zucwejcrn9p8h9'
REMOTE='/workspace/traffic_mtgnn'
REPO='ericng17/traffic-mtgnn-28cam'
RUN='mtgnn-learned-seed42-v1'
REPO_ROOT=Path(__file__).resolve().parents[2]
LOCAL=REPO_ROOT/'data/deploy/mtgnn-runpod-20261214'
PACKAGE=REPO_ROOT/'artifacts/packages/mtgnn-28-gpu-ready.zip'
KNOWN='/tmp/traffic-mtgnn-known-hosts'
BASE=['ssh','-F','/dev/null','-i','/home/eric/.ssh/id_ed25519','-o','IdentitiesOnly=yes',
      '-o','BatchMode=yes','-o','ConnectTimeout=12','-o','ServerAliveInterval=15',
      '-o','StrictHostKeyChecking=accept-new','-o','UserKnownHostsFile='+KNOWN]
SSH=BASE+['-o','ControlMaster=auto','-o','ControlPersist=600','-o','ControlPath=/tmp/traffic-mtgnn-ssh','-p','13770','root@45.143.122.41']
GATEWAY=BASE+['-tt','zucwejcrn9p8h9-644117bd@ssh.runpod.io']

def gateway(command, payload, timeout):
    """TTY echo/history off before sending payload; tokens never appear in argv."""
    process = subprocess.Popen(GATEWAY, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE)
    process.stdin.write(b"stty -echo -icanon min 1 time 0; unset HISTFILE; set +o history; printf '__MTGNN_READY__\\n'\n")
    process.stdin.flush()
    # A banner or echoed shell command cannot be accepted as the marker line.
    deadline = time.monotonic() + 30
    initial = b''
    while True:
        if time.monotonic() > deadline:
            process.kill()
            raise RuntimeError('GATEWAY_READY_TIMEOUT')
        if not select.select([process.stdout], [], [], 3)[0]:
            continue
        chunk = os.read(process.stdout.fileno(), 4096)
        initial += chunk
        (LOCAL/'state/gateway-init.log').write_bytes(initial)
        if not chunk:
            raise RuntimeError('GATEWAY_READY_FAILED')
        if b'__MTGNN_READY__\r\n' in initial or b'__MTGNN_READY__\n' in initial:
            break
    wrapper = ('import base64,json,subprocess\n'
               'r=subprocess.run('+repr(command)+',shell=True,input=base64.b64decode('+repr(base64.b64encode(payload or b'').decode())+'),capture_output=True)\n'
               'print("\\n__MTGNN_RESULT__"+base64.b64encode(json.dumps({"code":r.returncode,"out":base64.b64encode(r.stdout).decode(),"err":base64.b64encode(r.stderr).decode()}).encode()).decode(),flush=True)\n')
    bootstrap = 'import sys,base64;exec(base64.b64decode("".join(iter(sys.stdin.readline,"__MTGNN_CODE_END__\\n"))))'
    encoded = base64.b64encode(wrapper.encode())
    lines = b'\n'.join(encoded[i:i+2000] for i in range(0,len(encoded),2000))
    body = ('python3 -c '+shlex.quote(bootstrap)+'\n').encode()+lines+b'\n__MTGNN_CODE_END__\n'
    process.stdin.write(body)
    process.stdin.flush()
    import re
    stdout = b''
    deadline = time.monotonic() + timeout
    match = None
    while time.monotonic() < deadline:
        if not select.select([process.stdout], [], [], 3)[0]:
            continue
        chunk = os.read(process.stdout.fileno(), 65536)
        if not chunk:
            break
        stdout += chunk
        match = re.search(rb'__MTGNN_RESULT__([A-Za-z0-9+/=]+)\r?\n', stdout)
        if match:
            break
    if not match:
        process.kill()
        raise RuntimeError('GATEWAY_RETURN_PAYLOAD_MISSING_OR_TIMEOUT')
    result = json.loads(base64.b64decode(match[1]))
    # Send exit only after the stdin-reading bootstrap has finished, so its
    # buffered reader cannot consume the shell's exit line.
    try:
        process.communicate(b'exit\n', timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()
    out, err = base64.b64decode(result['out']), base64.b64decode(result['err'])
    if result['code']:
        # No secret-bearing input or command source is emitted on failure.
        raise RuntimeError('REMOTE_EXIT_'+str(result['code'])+': '+err.decode(errors='replace')[-3000:])
    return out


def run(command, payload=None, timeout=600, capture=False):
    transport=LOCAL/'transport.txt'
    if transport.exists() and transport.read_text().strip()=='gateway':
        output=gateway(command,payload,timeout)
    else:
        result=subprocess.run([*SSH,command],input=payload,
                              stdin=None if payload is not None else subprocess.DEVNULL,
                              capture_output=True,timeout=timeout)
        if result.returncode==255:
            transport.write_text('gateway')
            output=gateway(command,payload,timeout)
        elif result.returncode:
            raise RuntimeError('REMOTE_EXIT_'+str(result.returncode)+': '+result.stderr.decode(errors='replace')[-2500:])
        else:
            transport.write_text('direct')
            output=result.stdout
    if not capture:
        print(output.decode(errors='replace'),end='',flush=True)
    return output


def python(code, capture=False, timeout=600, interpreter='python3'):
    return run(interpreter+' -',code.encode(),capture=capture,timeout=timeout)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('action',choices=['inspect','prepare','token','launch','status','fetch','diagnose','progress','reset-transport','publish-package','prepare-https'])
    args=p.parse_args()
    (LOCAL/'state').mkdir(parents=True,exist_ok=True)
    if args.action=='reset-transport':
        try:
            subprocess.run([*SSH[:-1],'-O','exit',SSH[-1]],capture_output=True,timeout=5)
        except subprocess.TimeoutExpired:
            pass
        (LOCAL/'transport.txt').write_text('gateway')
        print('Switched to RunPod gateway')
    elif args.action=='publish-package':
        code='''from pathlib import Path
import json,hashlib
from huggingface_hub import HfApi
repo='ericng17/traffic-mtgnn-28cam'
p=Path('/home/eric/personal/traffic-platform/artifacts/packages/mtgnn-28-gpu-ready.zip')
api=HfApi(); commit=api.upload_file(path_or_fileobj=str(p),path_in_repo='prepared/mtgnn-28-gpu-ready.zip',repo_id=repo,commit_message='Upload verified portable MTGNN GPU package')
info=api.repo_info(repo,revision=commit.oid,files_metadata=True)
item=next(p for p in info.siblings if p.rfilename=='prepared/mtgnn-28-gpu-ready.zip')
assert item.lfs.sha256==hashlib.sha256(p.read_bytes()).hexdigest() and item.size==p.stat().st_size
print(json.dumps({'revision':commit.oid,'sha256':item.lfs.sha256,'bytes':item.size,'verified':True}))
'''
        result=subprocess.run(['/home/eric/personal/traffic-platform/.venv/bin/python','-c',code],capture_output=True,check=True,timeout=180)
        (LOCAL/'state/prepared-package-hf.json').write_bytes(result.stdout)
        print(result.stdout.decode())
    elif args.action=='prepare-https':
        receipt=json.loads((LOCAL/'state/prepared-package-hf.json').read_text())
        assert receipt['verified']
        python('''from pathlib import Path
import urllib.request,hashlib,zipfile
root=Path('/workspace/traffic_mtgnn');(root/'incoming').mkdir(parents=True,exist_ok=True)
target=root/'incoming/mtgnn-28-gpu-ready.zip'
url='https://huggingface.co/ericng17/traffic-mtgnn-28cam/resolve/'''+receipt['revision']+'''/prepared/mtgnn-28-gpu-ready.zip'
with urllib.request.urlopen(url,timeout=90) as response,target.open('wb') as out:
 while True:
  block=response.read(1048576)
  if not block:break
  out.write(block)
assert hashlib.sha256(target.read_bytes()).hexdigest()=='''+repr(receipt['sha256'])+'''
assert not list((root/'runs').glob('*'))
with zipfile.ZipFile(target) as z:z.extractall(root)
print('GPU HTTPS download and SHA-256 verification passed')
''',timeout=180)
        run('cd '+REMOTE+' && python3 -m venv --system-site-packages .venv && .venv/bin/python -m pip install --disable-pip-version-check -r training/requirements-gpu.txt -r training/mtgnn/requirements-backup.txt > incoming/install.log 2>&1',timeout=300)
        run('cd '+REMOTE+' && .venv/bin/python scripts/train_mtgnn.py verify-package && .venv/bin/python scripts/train_mtgnn.py preflight --device cuda --output incoming/gpu-preflight.json',timeout=300)
        output=run('cat '+REMOTE+'/incoming/gpu-preflight.json',capture=True)
        (LOCAL/'state/gpu-preflight.json').write_bytes(output)
        print(output.decode())
    elif args.action=='inspect':
        output=python('''import json,sys,shutil,subprocess
from pathlib import Path
import torch
env=dict(v.split(b'=',1) for v in Path('/proc/1/environ').read_bytes().split(b'\\0') if b'=' in v)
pod=env.get(b'RUNPOD_POD_ID',b'').decode()
assert pod=='zucwejcrn9p8h9','POD_IDENTITY_MISMATCH'
result={'pod_id':pod,'python':sys.version,'torch':str(torch.__version__),'cuda':torch.cuda.is_available(),
'cuda_version':torch.version.cuda,'gpu':torch.cuda.get_device_name(0) if torch.cuda.is_available() else None,
'gpu_status':subprocess.check_output(['nvidia-smi','--query-gpu=name,memory.total,memory.free,utilization.gpu','--format=csv,noheader'],text=True).strip(),
'workspace_disk':shutil.disk_usage('/workspace')._asdict(),'pod_stop_credentials_present':bool(env.get(b'RUNPOD_API_KEY'))}
print(json.dumps(result))
''',capture=True)
        (LOCAL/'state/gpu-inspection.json').write_bytes(output)
        print(output.decode())
    elif args.action=='prepare':
        report=json.loads((LOCAL/'state/gpu-inspection.json').read_text())
        assert report['pod_id']==POD and report['cuda'] and report['pod_stop_credentials_present']
        digest=hashlib.sha256(PACKAGE.read_bytes()).hexdigest()
        expected=json.loads(Path('/home/eric/personal/traffic-platform/docs/experiments/mtgnn-readiness.json').read_text())['gpu_package']['sha256']
        assert digest==expected
        run('mkdir -p '+REMOTE+'/incoming')
        run('cat > '+REMOTE+'/incoming/mtgnn-28-gpu-ready.zip',PACKAGE.read_bytes(),timeout=180)
        python('''from pathlib import Path
import zipfile,hashlib
root=Path('/workspace/traffic_mtgnn');archive=root/'incoming/mtgnn-28-gpu-ready.zip'
assert hashlib.sha256(archive.read_bytes()).hexdigest()=='''+repr(digest)+'''
assert not list((root/'runs').glob('*')),'Refuse re-extracting over an existing run'
with zipfile.ZipFile(archive) as z:z.extractall(root)
print('Transferred package SHA-256 verified')
''')
        run('cd '+REMOTE+' && python3 -m venv --system-site-packages .venv && .venv/bin/python -m pip install --disable-pip-version-check -r training/requirements-gpu.txt -r training/mtgnn/requirements-backup.txt > incoming/install.log 2>&1',timeout=300)
        run('cd '+REMOTE+' && .venv/bin/python scripts/train_mtgnn.py verify-package')
        run('cd '+REMOTE+' && .venv/bin/python scripts/train_mtgnn.py preflight --device cuda --output incoming/gpu-preflight.json',timeout=300)
        output=run('cat '+REMOTE+'/incoming/gpu-preflight.json',capture=True)
        (LOCAL/'state/gpu-preflight.json').write_bytes(output)
        print(output.decode())
    elif args.action=='token':
        token=Path('/home/eric/.cache/huggingface/token').read_bytes().strip()
        assert token and b'\n' not in token
        run('umask 077; mkdir -p '+REMOTE+'/secrets; cat > '+REMOTE+'/secrets/hf.token; chmod 600 '+REMOTE+'/secrets/hf.token',token+b'\n')
        output=python('''import sys,json,importlib.util
from pathlib import Path
root=Path('/workspace/traffic_mtgnn')
sys.path.insert(0,str(root/'src'));sys.path.insert(0,str(root/'training/ops'))
spec=importlib.util.spec_from_file_location('mtworkflow',root/'training/mtgnn/gpu_workflow.py')
m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
pod=m.bound_pod('zucwejcrn9p8h9')
from huggingface_hub import HfApi
api=HfApi(token=(root/'secrets/hf.token').read_text().strip())
assert api.whoami()['name']=='ericng17'
assert api.repo_info('ericng17/traffic-mtgnn-28cam').private is False
print(json.dumps({'pod':pod,'repo':'ericng17/traffic-mtgnn-28cam','hf_account_verified':True}))
''',capture=True,interpreter=REMOTE+'/.venv/bin/python')
        (LOCAL/'state/backup-preflight.json').write_bytes(output)
        print(output.decode())
    elif args.action=='launch':
        ready=json.loads((LOCAL/'state/backup-preflight.json').read_text())
        assert ready['pod']['pod_id']==POD and ready['hf_account_verified']
        run('cd '+REMOTE+' && .venv/bin/python training/mtgnn/gpu_workflow.py --repo '+REPO+
            ' --token-file '+REMOTE+'/secrets/hf.token --expected-pod '+POD+' --stop-after-backup')
    elif args.action=='progress':
        python('''from pathlib import Path
import json
root=Path('/workspace/traffic_mtgnn')
print(json.dumps({'incoming':{p.name:p.stat().st_size for p in (root/'incoming').glob('*') if p.is_file()},
'venv_exists':(root/'.venv/bin/python').exists(),'package_manifest_exists':(root/'PACKAGE_MANIFEST.json').exists()}))
''')
    elif args.action=='diagnose':
        run('tail -50 '+REMOTE+'/incoming/install.log')
    elif args.action=='status':
        python('''import json,subprocess
from pathlib import Path
root=Path('/workspace/traffic_mtgnn');name='mtgnn-learned-seed42-v1'
for path in (root/'backup'/name/'launch.json',root/'backup'/name/'workflow.json',root/'backup'/name/'supervisor.json',root/'runs'/name/'run.json',root/'runs'/name/'status.json'):
 if path.exists():
  value=json.loads(path.read_text())
  if path.name=='run.json':value={k:value[k] for k in ['experiment_id','device','torch','gpu','parameter_count','windows']}
  print(json.dumps({'path':str(path.relative_to(root)),'value':value}))
for path in (root/'backup'/name/'workflow.log',root/'backup'/name/'train.log'):
 if path.exists():print(path.name+':\\n'+'\\n'.join(path.read_text(errors='replace').splitlines()[-7:]))
print(subprocess.check_output(['nvidia-smi','--query-gpu=utilization.gpu,memory.used,memory.total','--format=csv,noheader'],text=True))
''')
    elif args.action=='fetch':
        payload=python('''from pathlib import Path
import io,tarfile,sys
root=Path('/workspace/traffic_mtgnn');buf=io.BytesIO()
with tarfile.open(fileobj=buf,mode='w:gz') as tar:
 for directory in ('runs','backup','final','incoming'):
  for path in (root/directory).rglob('*'):
   if path.is_file() and path.suffix in ('.json','.csv','.log') and path.stat().st_size<5000000:
    tar.add(path,arcname=str(path.relative_to(root)),recursive=False)
sys.stdout.buffer.write(buf.getvalue())
''',capture=True)
        (LOCAL/'state/remote-evidence.tar.gz').write_bytes(payload)
        print(json.dumps({'path':str(LOCAL/'state/remote-evidence.tar.gz'),'bytes':len(payload)}))


if __name__=='__main__':
    main()

