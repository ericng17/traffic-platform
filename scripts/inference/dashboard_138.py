"""Loopback dashboard for the active two-pod 138-camera inference job."""
import copy
import json
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import runpod_138_ops as ops

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / 'data/inference/138cam-v2'
STATE = {'workers': [], 'updated_at': None}
LOCK = threading.Lock()
HISTORY = {0: [], 1: []}

REMOTE = '''import json,sqlite3,subprocess,time,shutil
from pathlib import Path
index=SHARD
folder=Path('/workspace/traffic-138-results')/f'shard-{index:02d}'
db=sqlite3.connect('file:'+str(folder/'checkpoint.sqlite')+'?mode=ro',uri=True,timeout=10)
db.execute('BEGIN')
counts=dict(db.execute('SELECT status,COUNT(*) FROM images GROUP BY status'))
cameras=[dict(zip(['camera_id','total','ok','error','first_ok','last_ok'],r)) for r in db.execute("SELECT camera_id,COUNT(*),SUM(status='ok'),SUM(status='error'),MIN(CASE WHEN status='ok' THEN captured_at END),MAX(CASE WHEN status='ok' THEN captured_at END) FROM images GROUP BY camera_id ORDER BY camera_id")]
state={k:json.loads(v) for k,v in db.execute('SELECT key,value FROM state')}
outputs=db.execute('SELECT COUNT(*),COALESCE(SUM(rows),0) FROM outputs').fetchone()
alerts=db.execute('SELECT COUNT(*) FROM source_alerts').fetchone()[0]
db.close()
session=subprocess.run(['tmux','has-session','-t',f'traffic138-shard{index}'],capture_output=True).returncode==0
gpu=subprocess.run(['nvidia-smi','--query-gpu=name,utilization.gpu,memory.used,memory.total','--format=csv,noheader,nounits'],capture_output=True,text=True,timeout=10)
if gpu.returncode:raise RuntimeError('NVIDIA_SMI_FAILED')
name,util,used,total=[v.strip() for v in gpu.stdout.strip().split(',')]
disk=shutil.disk_usage(folder)
print(json.dumps({'shard':index,'sampled_at':time.time(),'session_running':session,'counts':counts,'cameras':cameras,'state':state,'exported_parts':outputs[0],'exported_rows':outputs[1],'source_alerts':alerts,'gpu':{'name':name,'utilization':float(util),'memory_used_mib':int(used),'memory_total_mib':int(total)},'disk_free_gib':round(disk.free/1024**3,2)}))
'''


def collect(index):
    try:
        result = json.loads(ops.py(index, REMOTE.replace('index=SHARD', f'index={index}'), capture=True, timeout=40))
        history = HISTORY[index]
        now, count = result['sampled_at'], result['counts'].get('ok', 0)
        history.append((now, count))
        history[:] = [(t, n) for t, n in history if now - t < 300]
        first_t, first_n = history[0]
        result['images_per_second'] = round((count-first_n)/(now-first_t), 2) if now-first_t >= 10 and count >= first_n else None
        result['rate_window_seconds'] = round(now-first_t)
        result['reachable'] = True
        return result
    except Exception as error:
        detail = (error.stderr or b'').decode(errors='replace')[-400:] if isinstance(error, subprocess.CalledProcessError) else str(error)[-400:]
        return {'shard': index, 'reachable': False, 'checked_at': time.time(),
                'error': type(error).__name__ + ': ' + detail}


def poll():
    with ThreadPoolExecutor(max_workers=2) as executor:
        while True:
            workers = list(executor.map(collect, [0, 1]))
            with LOCK:
                STATE.update(workers=workers, updated_at=time.time())
                payload = json.dumps(STATE, ensure_ascii=False)
            target = DATA / 'dashboard-status.json'
            temporary = target.with_suffix('.partial')
            temporary.write_text(payload)
            temporary.replace(target)
            time.sleep(30)


def read_json(path):
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return None


def snapshot():
    with LOCK:
        result = copy.deepcopy(STATE)
    controller = read_json(DATA / 'controller-status.json') or {}
    pid = controller.get('pid')
    try:
        command = Path(f'/proc/{int(pid)}/cmdline').read_bytes()
        controller['process_running'] = b'runpod_138_ops.py' in command and b'mirror' in command
    except (OSError, ValueError, TypeError):
        controller['process_running'] = False
    result['backup_controller'] = controller
    result['hf_backups'] = [read_json(DATA / f'shard-{index:02d}/hf-backup-check.json') for index in [0, 1]]
    result['served_at'] = time.time()
    result['poll_seconds'] = 30
    return result


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path in ('/', '/index.html'):
            raw = Path(__file__).with_suffix('.html').read_bytes()
            content_type = 'text/html; charset=utf-8'
        elif self.path == '/api/status':
            raw = json.dumps(snapshot(), ensure_ascii=False).encode()
            content_type = 'application/json; charset=utf-8'
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header('Content-Type', content_type)
        self.send_header('Content-Length', str(len(raw)))
        self.send_header('Cache-Control', 'no-store')
        self.send_header('X-Content-Type-Options', 'nosniff')
        self.send_header('Content-Security-Policy', "default-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; frame-ancestors 'none'")
        self.end_headers()
        self.wfile.write(raw)

    def log_message(self, *args):
        pass


if __name__ == '__main__':
    DATA.mkdir(parents=True, exist_ok=True)
    threading.Thread(target=poll, daemon=True).start()
    print('138-camera inference dashboard: http://127.0.0.1:8791', flush=True)
    ThreadingHTTPServer(('127.0.0.1', 8791), Handler).serve_forever()
