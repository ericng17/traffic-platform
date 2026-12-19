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
VERIFICATION = ROOT / 'data/validation/inference138-cloud-clean-20261218/full-verification.json'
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
backup_root=folder.parent/'.hf-backup'/f'shard-{index:02d}'
backup={}
for filename,key in [('supervisor.json','supervisor'),('status.json','status'),('last-success.json','last_success')]:
 try:backup[key]=json.loads((backup_root/filename).read_text())
 except (OSError,ValueError):backup[key]={}
try:
 command=Path(f"/proc/{int(backup['supervisor']['pid'])}/cmdline").read_bytes()
 backup['process_running']=b'hf_direct_backup_138.py' in command and b'watch' in command
except (OSError,ValueError,TypeError,KeyError):backup['process_running']=False
print(json.dumps({'shard':index,'sampled_at':time.time(),'session_running':session,'counts':counts,'cameras':cameras,'state':state,'exported_parts':outputs[0],'exported_rows':outputs[1],'source_alerts':alerts,'gpu':{'name':name,'utilization':float(util),'memory_used_mib':int(used),'memory_total_mib':int(total)},'disk_free_gib':round(disk.free/1024**3,2),'backup':backup}))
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
            time.sleep(30)


def read_json(path):
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return None


def backup_status(workers, verification, now=None):
    now = time.time() if now is None else now
    verified_shards = {s['shard']: s for s in verification.get('shards', [])}
    by_shard = {w['shard']: w for w in workers}
    reports, statuses = [], {}
    for index in [0, 1]:
        worker = by_shard.get(index, {})
        backup = worker.get('backup') or {}
        supervisor, status = backup.get('supervisor') or {}, backup.get('status') or {}
        age = now - supervisor.get('heartbeat_at', 0)
        active = bool(worker.get('reachable') and backup.get('process_running')
                      and supervisor.get('enabled') and -15 <= age <= 120)
        failed = status.get('phase') == 'error' or supervisor.get('last_exit_code') not in (None, 0)
        statuses[index] = {'active': active, 'phase': status.get('phase', 'not_configured'),
                           'files_verified': status.get('files_verified'),
                           'files_total': status.get('files_total'), 'error': status.get('error'),
                           'interval_seconds': supervisor.get('interval_seconds'),
                           'next_run_at': supervisor.get('next_run_at'), 'failed': failed}
        report = backup.get('last_success') or {}
        dataset_receipt = (report.get('repository') == 'ericng17/traffic-yolov8-138cam-inference'
                           and report.get('private') is True
                           and isinstance(report.get('snapshot_commit'), str)
                           and len(report['snapshot_commit']) == 40
                           and all(c in '0123456789abcdef' for c in report['snapshot_commit']))
        encrypted_receipt = (report.get('storage_mode') == 'encrypted_bucket'
                             and report.get('bucket_uri') == 'hf://buckets/ericng17/traffic-platform-backups'
                             and report.get('state') == 'COMMITTED' and report.get('encrypted') is True
                             and report.get('encryption') == 'age'
                             and isinstance(report.get('descriptor_sha256'), str)
                             and len(report['descriptor_sha256']) == 64
                             and isinstance(report.get('descriptor_key'), str)
                             and report['descriptor_key'].startswith(f'inference138/v1/shard-{index:02d}/'))
        valid = (report.get('passed') is True and report.get('mode') == 'direct_gpu_to_hf'
                 and report.get('shard') == index
                 and isinstance(report.get('committed_rows'), int) and report['committed_rows'] > 0
                 and (dataset_receipt or encrypted_receipt))
        if not valid:
            report = ({'passed': True, 'committed_rows': verified_shards[index]['rows'],
                       'verified_at': verification.get('finished_at'),
                       'source_snapshot_at': verified_shards[index].get('snapshot_created_at'),
                       'snapshot_commit': verification.get('revision'), 'mode': 'verified_local_offload'}
                      if verification.get('passed') and index in verified_shards else None)
        reports.append(report)
    active = sum(s['active'] for s in statuses.values())
    has_direct = all(r and r.get('mode') == 'direct_gpu_to_hf' for r in reports)
    failed = any(s['failed'] for s in statuses.values())
    healthy = active == 2 and has_direct and not failed
    if healthy:
        label = 'Backup GPU → HF đang chạy'
    elif active == 2:
        label = 'Backup đang retry' if failed else 'Đang xác minh backup GPU → HF'
    elif active:
        label = f'Backup GPU → HF: {active}/2 tiến trình khả dụng'
    else:
        label = 'Chưa xác nhận backup GPU → HF đang chạy'
    controller = {'process_running': active == 2, 'healthy': healthy, 'mode': 'direct_gpu_to_hf',
                  'label': label, 'shards': statuses,
                  'note': 'Backup mã hóa age vào Bucket HF public, snapshot/readback trên từng GPU; '
                          'khóa giải mã giữ ngoài GPU và không mirror counts/checkpoint qua máy cá nhân. '
                          'Chu kỳ theo lịch từng shard; không chạy chồng và retry snapshot đang dở khi lỗi.'}
    return controller, reports


def snapshot():
    with LOCK:
        result = copy.deepcopy(STATE)
    verification = read_json(VERIFICATION) or {}
    result['backup_controller'], result['hf_backups'] = backup_status(result['workers'], verification)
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
    threading.Thread(target=poll, daemon=True).start()
    print('138-camera inference dashboard: http://127.0.0.1:8791', flush=True)
    ThreadingHTTPServer(('127.0.0.1', 8791), Handler).serve_forever()
