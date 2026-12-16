"""Publish a consistent local inference snapshot to the user's private HF dataset."""
import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import tarfile
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from huggingface_hub import HfApi, hf_hub_download

ROOT=Path('/home/eric/personal/traffic-platform')
DEPLOY=Path('/home/eric/personal/traffic-platform/data/deploy/inference138-runpod-20261216/deployment')
REPO='ericng17/traffic-yolov8-138cam-inference'


def sha(path):
    h=hashlib.sha256()
    with Path(path).open('rb') as source:
        for block in iter(lambda:source.read(1024*1024),b''):h.update(block)
    return h.hexdigest()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--shard',type=int,choices=[0,1],required=True)
    args=parser.parse_args()
    source=ROOT/f'data/inference/138cam-v2/shard-{args.shard:02d}'
    manifest=json.loads((source/'committed_outputs.json').read_text())
    runtime=json.loads((source/'detector-runtime.json').read_text())
    db=sqlite3.connect('file:'+str(source/'checkpoint.sqlite')+'?mode=ro',uri=True)
    assert db.execute('PRAGMA quick_check').fetchone()[0]=='ok'
    selected=[dict(zip(['batch_id','path','sha256','rows'],r)) for r in
              db.execute('SELECT batch_id,path,sha256,rows FROM outputs ORDER BY batch_id')]
    assert selected==manifest['parts'],'SNAPSHOT_MANIFEST_DB_MISMATCH'
    states=dict(db.execute('SELECT status,COUNT(*) FROM images GROUP BY status'))
    identity=db.execute('SELECT value FROM identity').fetchone()[0]
    db.close()
    api=HfApi()
    account=api.whoami()
    assert account['name']=='ericng17'
    info=api.repo_info(REPO,repo_type='dataset')
    assert info.private,'BACKUP_REPOSITORY_MUST_REMAIN_PRIVATE'
    stage_root=ROOT/'data/deploy/inference138-runpod-20261216/hf-staging'
    stage_root.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(dir=stage_root,prefix=f'shard-{args.shard}-') as directory:
        stage=Path(directory)
        files={}
        for name in ['checkpoint.sqlite','committed_outputs.json','detector-runtime.json','status.json']:
            if (source/name).exists():files[name]=source/name
        for part in selected:
            assert sha(source/part['path'])==part['sha256']
            files[part['path']]=source/part['path']
        checksums={}
        for relative,path in files.items():
            target=stage/relative;target.parent.mkdir(parents=True,exist_ok=True)
            try:os.link(path,target)
            except OSError:shutil.copyfile(path,target)
            checksums[relative]=sha(target)
        snapshot={'schema_version':1,'created_at':datetime.now(timezone.utc).isoformat(),
                  'shard':args.shard,'workspace_identity':identity,'detector_id':runtime['detector_id'],
                  'source_image_states':states,'committed_rows':sum(p['rows'] for p in selected),
                  'files':checksums}
        (stage/'snapshot-manifest.json').write_text(json.dumps(snapshot,indent=2)+'\n')
        prefix=f'runs/138cam-v2/shard-{args.shard:02d}'
        commit=api.upload_folder(repo_id=REPO,repo_type='dataset',folder_path=stage,path_in_repo=prefix,
                    allow_patterns=list(files)+['snapshot-manifest.json'],
                    commit_message=f'Backup shard {args.shard}: {snapshot["committed_rows"]} committed image counts')
        revision=commit.oid
        # Fresh readback of the ledger, selection and every committed part, pinned to this commit.
        with tempfile.TemporaryDirectory(dir=stage_root,prefix='hf-readback-') as readback:
            for relative,expected in checksums.items():
                downloaded=hf_hub_download(REPO,prefix+'/'+relative,repo_type='dataset',revision=revision,
                                           cache_dir=readback,force_download=True)
                assert sha(downloaded)==expected,('HF_READBACK_CHECKSUM_MISMATCH',relative)
        artifacts=stage/'artifacts';artifacts.mkdir()
        for filename in ['config/inference-138.json','config/detector-138.json',
                         'config/cameras/cohort-138.json','config/cameras/roi-138.approved.json','uv.lock']:
            target=artifacts/filename;target.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(ROOT/filename,target)
        original=json.loads((ROOT/'config/artifacts-28.json').read_text())['recovery_sources']['yolo_weights']
        (artifacts/'weights-reference.json').write_text(json.dumps(original,indent=2)+'\n')
        with tarfile.open(DEPLOY/'source.tar.gz','r:gz') as src,tarfile.open(artifacts/'inference-source.tar.gz','w:gz') as dst:
            for member in src:
                if member.name=='artifacts/yolo/best_counting.pt':continue
                assert member.isfile() and not any(x in Path(member.name).parts for x in ['.env','.secrets','.ssh'])
                dst.addfile(member,src.extractfile(member))
        artifact_commit=api.upload_folder(repo_id=REPO,repo_type='dataset',folder_path=artifacts,
                                          path_in_repo='artifacts',commit_message='Pin approved ROI, model reference and inference source')
        report={'passed':True,'repository':REPO,'private':True,'shard':args.shard,
                'snapshot_commit':revision,'artifacts_commit':artifact_commit.oid,
                'committed_rows':snapshot['committed_rows'],'files_readback_verified':len(checksums),
                'checkpoint_sha256':checksums['checkpoint.sqlite'],
                'verified_at':datetime.now(timezone.utc).isoformat()}
        (source/'hf-backup-check.json').write_text(json.dumps(report,indent=2)+'\n')
        print(json.dumps(report,indent=2))


if __name__=='__main__':main()
