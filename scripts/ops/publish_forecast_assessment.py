#!/usr/bin/env python3
"""Publish small assessment evidence plus VPS-only snapshots as an encrypted HF backup."""

import argparse
import base64
import getpass
import io
import json
import os
from pathlib import Path
import shlex
import subprocess
import tarfile
import tempfile

REMOTE = r'''
import base64,gzip,hashlib,io,json,math,os,pathlib,re,shutil,sys,tarfile,uuid
payload=json.load(sys.stdin)
root=pathlib.Path('/opt/traffic-platform')
job=pathlib.Path(payload['job'])
if not re.fullmatch(r'forecast-assessment-\d{8}T\d{6}Z-[a-f0-9]{8}',job.name) or job.parent!=root/'data/validation':
 raise RuntimeError('ASSESSMENT_JOB_PATH_GUARD')
measured=job/'measurements'
benchmark=json.loads((measured/'vps-benchmark.json').read_text())
service=json.loads((measured/'service-replay.json').read_text())
if not benchmark['complete'] or not service.get('owned_test_database_removed'):raise RuntimeError('ASSESSMENT_NOT_COMPLETE')
def sha(path):return hashlib.sha256(path.read_bytes()).hexdigest()
for name,key in [('service-source-snapshot.jsonl.gz','source_snapshot_sha256')]:
 if sha(measured/name)!=service[key]:raise RuntimeError('SERVICE_SNAPSHOT_CHECKSUM_MISMATCH')
live=json.loads((measured/'live-evaluation.json').read_text())
if sha(measured/'live-evaluation-snapshot.jsonl.gz')!=live['snapshot_sha256']:raise RuntimeError('LIVE_SNAPSHOT_CHECKSUM_MISMATCH')
# Independent scalar recomputation from the frozen snapshot, without the evaluation accumulator.
stats={}
with gzip.open(measured/'live-evaluation-snapshot.jsonl.gz','rt') as stream:
 next(stream)
 for line in stream:
  row=json.loads(line)
  for h,selected in row['selected'].items():
   for p,y in zip(selected['prediction'],selected['truth']):
    if y is None:continue
    for scope in ('all_matured','issued_before_target'):
     if scope=='issued_before_target' and selected['available_lead_minutes']<=0:continue
     record=stats.setdefault((row['model_id'],h,scope),[0,0.])
     record[0]+=1;record[1]+=abs(sum(p)-sum(y))
for model in live['models'].values():
 for h in ('15','30','60'):
  for scope in ('all_matured','issued_before_target'):
   n,error=stats.get((model['model_id'],h,scope),(0,0.))
   actual=model[scope]['horizons_minutes'][h]['total_vehicles']
   if n!=actual['n'] or (n and not math.isclose(error/n,actual['mae'],abs_tol=1e-10)):
    raise RuntimeError('INDEPENDENT_LIVE_METRIC_RECOMPUTATION_FAILED')
publication=job/('publication-'+uuid.uuid4().hex[:8]);publication.mkdir(mode=0o700)
report=publication/'report';report.mkdir()
raw=base64.b64decode(payload['archive'])
with tarfile.open(fileobj=io.BytesIO(raw),mode='r:gz') as archive:archive.extractall(report,filter='data')
evidence=publication/'vps-private-evidence';evidence.mkdir()
for name in ('service-source-snapshot.jsonl.gz','live-evaluation-snapshot.jsonl.gz'):
 shutil.copy2(measured/name,evidence/name)
shutil.copytree(measured/'service-inputs',evidence/'service-inputs')
executed=publication/'executed-source'
shutil.copytree(root/'src/traffic_platform',executed/'traffic_platform',ignore=shutil.ignore_patterns('__pycache__','*.pyc'))
if sha(executed/'traffic_platform/forecast_benchmark.py')!=benchmark['benchmark_source_sha256']:
 raise RuntimeError('EXECUTED_BENCHMARK_SOURCE_CHANGED')
shutil.copytree(root/'artifacts/live-28-20261220',publication/'bundles',ignore=shutil.ignore_patterns('__pycache__'))
verification={'state':'VERIFIED','independent_live_scalar_metrics':'all selected horizons and timely subsets match',
 'service_source_snapshot_sha256':service['source_snapshot_sha256'],
 'live_snapshot_sha256':live['snapshot_sha256'],'owned_test_database_removed':True,
 'executed_benchmark_sha256':benchmark['benchmark_source_sha256']}
(publication/'verification.json').write_text(json.dumps(verification,indent=2)+'\n')
sys.path.insert(0,str(root/'src'))
from traffic_platform.backup_bundle import seal,save_json
from traffic_platform.backup_cli import load_config,upload_container
config=load_config(root/'config/backup-hf.json')
for line in (root/'.secrets/hf-backup.env').read_text().splitlines():
 if line.startswith('HF_TOKEN='):os.environ['HF_TOKEN']=line.split('=',1)[1].strip().strip('"').strip("'")
sealed=job/('sealed-'+uuid.uuid4().hex[:8])
descriptor=seal(publication,sealed,config['recipients_file'],config['age_binary'],prefix='evaluations/forecast-28/v1')
receipt=upload_container(config,sealed)
if receipt['state']!='COMMITTED':raise RuntimeError('CLOUD_ASSESSMENT_NOT_COMMITTED')
save_json(job/'cloud-receipt.json',receipt)
print(json.dumps({'receipt':receipt,'verification':verification,'publication':str(publication)}))
'''


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    root = Path(args.output)
    events = [json.loads(line) for line in (root / 'operator-run.log').read_text().splitlines() if line.startswith('{')]
    job = next(r['remote_job'] for r in reversed(events) if r.get('phase') == 'done')
    blob = io.BytesIO()
    with tarfile.open(fileobj=blob, mode='w:gz') as archive:
        for path in sorted(root.rglob('*')):
            if path.is_file() and path.name not in ('cloud-receipt.json', 'publication-verification.json'):
                archive.add(path, arcname=path.relative_to(root))
        for path in [Path('src/traffic_platform/forecast_evaluation.py'), Path('src/traffic_platform/forecast_benchmark.py'),
                     *Path('scripts/ops').glob('*forecast_assessment.py'), Path('scripts/ops/benchmark_forecast_api.py'),
                     Path('tests/test_forecast_evaluation.py'), Path('tests/test_forecast_benchmark.py'),
                     Path('docs/FORECAST_EVALUATION_RUNBOOK.md'),
                     Path('docs/baselines/forecast-assessment-20261220.json'), Path('config/artifacts-28.json'),
                     Path('artifacts/datasets/yolov8-28cam-1min-v1/metadata.json')]:
            archive.add(path, arcname='repository/' + path.as_posix())
    password = getpass.getpass('VPS SSH password: ')
    with tempfile.TemporaryDirectory(prefix='forecast-assessment-publish-') as directory:
        askpass = Path(directory) / 'askpass'
        askpass.write_text('#!/bin/sh\nprintf "%s\\n" "$TRAFFIC_ASSESSMENT_PUBLISH_PASSWORD"\n')
        askpass.chmod(0o700)
        env = dict(os.environ, SSH_ASKPASS=str(askpass), SSH_ASKPASS_REQUIRE='force',
                   TRAFFIC_ASSESSMENT_PUBLISH_PASSWORD=password)
        command = ['ssh', '-F', '/dev/null', '-o', 'StrictHostKeyChecking=yes', '-o', 'ConnectTimeout=10',
                   '-o', 'ServerAliveInterval=30', '-o', 'PreferredAuthentications=password,keyboard-interactive',
                   '-o', 'NumberOfPasswordPrompts=1', '-p', '6418', 'root@103.238.234.214',
                   shlex.join(['python3', '-c', REMOTE])]
        response = subprocess.run(command, input=json.dumps({'job': job, 'archive': base64.b64encode(blob.getvalue()).decode()}),
                                  env=env, capture_output=True, text=True, timeout=900)
        if response.returncode:
            print(response.stderr[-2500:])
            raise SystemExit(response.returncode)
        result = json.loads(response.stdout)
        for name, value in [('cloud-receipt.json', result['receipt']),
                            ('publication-verification.json', {**result['verification'], 'vps_publication': result['publication']})]:
            (root / name).write_text(json.dumps(value, indent=2) + '\n')
        print(json.dumps(result))


if __name__ == '__main__':
    main()
