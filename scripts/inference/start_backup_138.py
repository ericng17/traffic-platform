import json
import os
import subprocess
import time
from pathlib import Path

root=Path('/home/eric/personal/traffic-platform')
work=root/'data/inference/138cam-v2';work.mkdir(parents=True,exist_ok=True)
pid_file=work/'controller.pid'
if pid_file.exists():
    pid=int(pid_file.read_text())
    try:
        command=Path(f'/proc/{pid}/cmdline').read_bytes()
        if b'runpod_138_ops.py' in command and b'mirror' in command:
            print(json.dumps({'already_running':True,'pid':pid}));raise SystemExit(0)
    except FileNotFoundError:pass
with (work/'controller.log').open('ab',buffering=0) as log:
    process=subprocess.Popen(['python3','-u',str(root/'scripts/inference/runpod_138_ops.py'),'mirror'],
                             stdin=subprocess.DEVNULL,stdout=log,stderr=subprocess.STDOUT,
                             start_new_session=True,cwd=root)
time.sleep(0.3)
if process.poll() is not None:raise RuntimeError('BACKUP_CONTROLLER_FAILED_TO_START')
print(json.dumps({'started':True,'pid':process.pid,'log':str(work/'controller.log')}))
