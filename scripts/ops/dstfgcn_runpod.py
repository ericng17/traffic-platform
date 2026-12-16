"""Bound SSH operations for the user-provided DSTFGCN RunPod; no credentials in logs."""
import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import subprocess
import shlex
import select
import time
import tarfile

HOST = 'root@213.173.99.23'
REMOTE = '/workspace/traffic_dstfgcn'
REPO_ROOT = Path(__file__).resolve().parents[2]
LOCAL = REPO_ROOT / 'data/deploy/dstfgcn-runpod-20261214'
PACKAGE = REPO_ROOT / 'artifacts/packages/dstfgcn-28-gpu-ready.zip'
SSH = ['ssh', '-F', '/dev/null', '-i', '/home/eric/.ssh/id_ed25519', '-p', '28933',
       '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=15', '-o', 'ServerAliveInterval=15',
       '-o', 'UserKnownHostsFile=/tmp/traffic-dstfgcn-known-hosts', HOST]
GATEWAY = ['ssh', '-F', '/dev/null', '-i', '/home/eric/.ssh/id_ed25519',
           '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=15', '-o', 'ServerAliveInterval=15',
           '-o', 'UserKnownHostsFile=/tmp/traffic-dstfgcn-known-hosts', '-tt',
           '5ocylhvff718gx-644118b1@ssh.runpod.io']


def gateway(command, payload, timeout):
    """TTY echo/history off before sending payload; tokens never appear in argv."""
    process = subprocess.Popen(GATEWAY, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE)
    process.stdin.write(b"stty -echo -icanon min 1 time 0; unset HISTFILE; set +o history; printf '__DSTFGCN_READY__\\n'\n")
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
        if b'__DSTFGCN_READY__\r\n' in initial or b'__DSTFGCN_READY__\n' in initial:
            break
    wrapper = ('import base64,json,subprocess\n'
               'r=subprocess.run('+repr(command)+',shell=True,input=base64.b64decode('+repr(base64.b64encode(payload or b'').decode())+'),capture_output=True)\n'
               'print("\\n__DSTFGCN_RESULT__"+base64.b64encode(json.dumps({"code":r.returncode,"out":base64.b64encode(r.stdout).decode(),"err":base64.b64encode(r.stderr).decode()}).encode()).decode(),flush=True)\n')
    bootstrap = 'import sys,base64;exec(base64.b64decode("".join(iter(sys.stdin.readline,"__DSTFGCN_CODE_END__\\n"))))'
    encoded = base64.b64encode(wrapper.encode())
    lines = b'\n'.join(encoded[i:i+2000] for i in range(0,len(encoded),2000))
    body = ('python3 -c '+shlex.quote(bootstrap)+'\n').encode()+lines+b'\n__DSTFGCN_CODE_END__\n'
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
        match = re.search(rb'__DSTFGCN_RESULT__([A-Za-z0-9+/=]+)\r?\n', stdout)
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
    out = gateway(command, payload, timeout)
    if not capture:
        print(out.decode(errors='replace'), end='', flush=True)
    return out


def python(code, capture=False, timeout=600):
    return run('python3 -', code.encode(), capture=capture, timeout=timeout)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('action', choices=['prepare', 'resume-prepare', 'ops', 'token', 'launch', 'recover-launch', 'status', 'fetch', 'preflight-report', 'diagnose', 'probe'])
    a = p.parse_args()
    (LOCAL / 'state').mkdir(parents=True, exist_ok=True)
    if a.action == 'probe':
        code='import json,os;print("DSTFGCN_PROBE:",json.dumps({"cwd":os.getcwd(),"ready":True}))'
        result=subprocess.run(GATEWAY,input=('stty -echo\npython3 -c '+shlex.quote(code)+'\nexit\n').encode(),capture_output=True,timeout=45)
        print(result.stdout.decode(errors='replace')[-4000:])
        print(result.stderr.decode(errors='replace')[-1000:])
    elif a.action in ('prepare','resume-prepare'):
        digest = hashlib.sha256(PACKAGE.read_bytes()).hexdigest()
        if a.action == 'prepare':
            run('mkdir -p ' + REMOTE + '/incoming')
            run('cat > '+REMOTE+'/incoming/dstfgcn-28-gpu-ready.zip',PACKAGE.read_bytes(),timeout=180)
        python('''from pathlib import Path
import hashlib,zipfile
p=Path('/workspace/traffic_dstfgcn/incoming/dstfgcn-28-gpu-ready.zip')
assert hashlib.sha256(p.read_bytes()).hexdigest()==''' + repr(digest) + '''
with zipfile.ZipFile(p) as z:z.extractall('/workspace/traffic_dstfgcn')
print('Package transferred and hash verified',flush=True)
''')
        run('cd ' + REMOTE + ' && python3 -m venv --system-site-packages .venv && .venv/bin/python -m pip install --disable-pip-version-check -r training/requirements-gpu.txt "huggingface_hub==2.4.0" > incoming/install.log 2>&1', timeout=300)
        run('cd ' + REMOTE + ' && .venv/bin/python scripts/train_dstfgcn.py verify-package && .venv/bin/python scripts/train_dstfgcn.py preflight --device cuda --output data/validation/dstfgcn-gpu-preflight.json', timeout=300)
        python('''import json,os,urllib.request
from pathlib import Path
env=dict(item.split(b'=',1) for item in Path('/proc/1/environ').read_bytes().split(b'\\0') if b'=' in item)
pod=env.get(b'RUNPOD_POD_ID',b'').decode()
key=env.get(b'RUNPOD_API_KEY',b'').decode()
assert pod and key,'POD_STOP_CREDENTIALS_UNAVAILABLE'
req=urllib.request.Request('https://api.runpod.io/v2/pods/'+pod,headers={'Authorization':'Bearer '+key})
with urllib.request.urlopen(req,timeout=30) as r:info=json.load(r)
assert info['id']==pod and 'stop' in info.get('actions',[])
record={'pod_id':pod,'stop_available':True,'status':info['status']}
Path('/workspace/traffic_dstfgcn/incoming/pod-binding.json').write_text(json.dumps(record,indent=2))
print(json.dumps(record))
''')
    elif a.action == 'diagnose':
        run('tail -60 '+REMOTE+'/incoming/install.log')
    elif a.action == 'ops':
        archive=LOCAL/'payload.tar.gz'
        with tarfile.open(archive,'w:gz') as tar:
            for path in sorted((REPO_ROOT/'training/ops').glob('*.py')):
                tar.add(path,arcname='training/ops/'+path.name,recursive=False)
        run('tar -xzf - -C '+REMOTE,archive.read_bytes(),timeout=120)
        run('cd '+REMOTE+' && python3 -m compileall -q training/ops')
    elif a.action == 'token':
        token=Path('/home/eric/.cache/huggingface/token').read_bytes().strip()
        assert token and b'\n' not in token
        run('umask 077; mkdir -p '+REMOTE+'/secrets; cat > '+REMOTE+'/secrets/hf.token; chmod 600 '+REMOTE+'/secrets/hf.token',token+b'\n')
        run('cd '+REMOTE+' && .venv/bin/python training/ops/launch.py --check')
    elif a.action == 'launch':
        run('cd '+REMOTE+' && .venv/bin/python training/ops/launch.py --launch')
    elif a.action == 'recover-launch':
        python('''from pathlib import Path
import json,os,shutil
root=Path('/workspace/traffic_dstfgcn'); name='dstfgcn-knn4-seed42-v1'
state=root/'backup'/name; run=root/'runs'/name
workflow=json.loads((state/'workflow.json').read_text())
assert workflow['state']=='failed_pod_kept_running',workflow['state']
assert not (run/'run.json').exists() and not (run/'last.pt').exists(),'Refuse moving a real training run'
launch=json.loads((state/'launch.json').read_text())
status=Path('/proc')/str(launch['worker_pid'])/'status'
if status.exists():assert 'State:\\tZ' in status.read_text(),'Old worker still alive'
target=root/'runs'/(name+'-failed-initial-launch')
assert not target.exists()
run.rename(target)
(state/'launch.json').rename(state/'failed-launch.json')
print('Preserved initial launch failure; no full-training checkpoint was overwritten')
''')
        run('cd '+REMOTE+' && .venv/bin/python training/ops/launch.py --launch')
    elif a.action == 'preflight-report':
        payload=python("from pathlib import Path\nprint(Path('/workspace/traffic_dstfgcn/data/validation/dstfgcn-gpu-preflight.json').read_text())",capture=True)
        (LOCAL/'state/gpu-preflight.json').write_bytes(payload)
        print(payload.decode())
    elif a.action == 'status':
        run('cd '+REMOTE+' && .venv/bin/python training/ops/launch.py --status')
    elif a.action == 'fetch':
        payload=python('''from pathlib import Path
import io,tarfile,sys
root=Path('/workspace/traffic_dstfgcn')
buf=io.BytesIO()
with tarfile.open(fileobj=buf,mode='w:gz') as tar:
 for dirname in ('runs','backup','final','data/validation'):
  for p in (root/dirname).rglob('*'):
   if p.is_file() and p.suffix in ('.json','.csv','.log') and p.stat().st_size<5000000:
    tar.add(p,arcname=str(p.relative_to(root)),recursive=False)
sys.stdout.buffer.write(buf.getvalue())
''',capture=True)
        (LOCAL/'state/remote-evidence.tar.gz').write_bytes(payload)
        print(json.dumps({'path':str(LOCAL/'state/remote-evidence.tar.gz'),'bytes':len(payload)}))


if __name__=='__main__':
    main()
