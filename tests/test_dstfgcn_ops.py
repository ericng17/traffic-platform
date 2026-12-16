import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import tarfile
import unittest
from argparse import Namespace
from unittest.mock import patch
from unittest.mock import MagicMock

import pytest

pytest.importorskip('torch')

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))
sys.path.insert(0, str(ROOT / 'training/ops'))
from train_with_hf_backup import clean_training_env, take_snapshot  # noqa: E402
import train_with_hf_backup as supervisor  # noqa: E402

spec = importlib.util.spec_from_file_location('dstfgcn_launch', str(ROOT / 'training/ops/launch.py'))
launch = importlib.util.module_from_spec(spec)
spec.loader.exec_module(launch)


def fixture_run(root):
    import torch
    from traffic_platform.training.common import sha256
    run = root / 'run'
    run.mkdir()
    common = {'experiment_id':'fixture-experiment','best_epoch':0,'best_score':1.,'next_epoch':1}
    torch.save(common,run/'best.pt')
    torch.save({**common,'best_sha256':sha256(run/'best.pt'),'global_step':1},run/'last.pt')
    (run/'run.json').write_text(json.dumps({'experiment_id':'fixture-experiment','config':{'dataset_id':'fixture-dataset'}}))
    (run/'validation-epoch-001.json').write_text('{}')
    (run/'history.csv').write_text('epoch,global_step\n1,1\n')
    return run


class OpsTests(unittest.TestCase):
    def test_actual_checkpoint_snapshot_has_matching_identity_and_hash(self):
        from traffic_platform.training.common import read_json, sha256
        with tempfile.TemporaryDirectory() as tmp:
            run = fixture_run(Path(tmp))
            snapshot = take_snapshot(run, Path(tmp)/'snapshots')
            manifest = read_json(snapshot / 'snapshot.json')
            self.assertEqual(manifest['epoch'], 1)
            self.assertEqual(manifest['dataset_id'], read_json(run / 'run.json')['config']['dataset_id'])
            for name, info in manifest['files'].items():
                self.assertEqual(sha256(snapshot / name), info['sha256'])

    def test_mixed_best_checkpoint_is_rejected(self):
        import torch
        with tempfile.TemporaryDirectory() as tmp:
            work = fixture_run(Path(tmp))
            best = torch.load(work / 'best.pt', weights_only=True)
            best['best_score'] += 1
            torch.save(best, work / 'best.pt')
            with self.assertRaisesRegex(ValueError, 'ADVANCED_DURING_SNAPSHOT'):
                take_snapshot(work, Path(tmp) / 'snapshots')

    def test_only_bound_pod_can_be_stopped(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'incoming').mkdir()
            (root / 'incoming/pod-binding.json').write_text(json.dumps({'pod_id': 'expected'}))
            with patch.object(launch, 'ROOT', root), patch.object(launch, 'pod_credentials', return_value=('other', 'fixture')):
                with patch('urllib.request.urlopen') as request:
                    with self.assertRaisesRegex(ValueError, 'POD_IDENTITY_CHANGED'):
                        launch.bound_pod(stop=True)
                    request.assert_not_called()

    def test_training_environment_does_not_receive_upload_token(self):
        with patch.dict('os.environ', {'HF_TOKEN': 'fixture', 'HUGGINGFACE_HUB_TOKEN': 'fixture'}):
            self.assertNotIn('HF_TOKEN', clean_training_env())
            self.assertNotIn('HUGGINGFACE_HUB_TOKEN', launch.environment())

    def test_supervisor_logs_outside_empty_training_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            command = root / 'command.json'
            command.write_text(json.dumps(['python', '-V']))
            args = Namespace(run=root/'run', state=root/'backup', command=command,
                             repo='fixture', run_name='fixture', token_file=root/'not-read',
                             hf_bin='hf', poll_seconds=0)
            child = MagicMock(pid=123)
            child.poll.return_value = 0
            child.wait.return_value = 0
            with patch.object(supervisor.subprocess, 'Popen', return_value=child) as start:
                with patch.object(supervisor, 'take_snapshot', return_value=root/'snapshot'):
                    with patch.object(supervisor, 'upload_snapshot', return_value={'verified':True}):
                        self.assertEqual(supervisor.supervise(args), 0)
            self.assertEqual(Path(start.call_args.kwargs['stdout'].name), root/'backup/train.log')
            self.assertEqual(list((root/'run').iterdir()), [])

    def test_final_archive_has_weights_metrics_graphs_and_excludes_credentials(self):
        import numpy as np
        import torch
        from traffic_platform.training.common import sha256
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            run = fixture_run(root)
            state = root/'backup'
            state.mkdir()
            (state/'train.log').write_text('fixture log')
            last = torch.load(run/'last.pt',weights_only=True)
            last['config']={'dataset_id':'fixture-dataset'}
            torch.save(last,run/'last.pt')
            (run/'status.json').write_text(json.dumps({'state':'complete','test_evaluated':True}))
            (run/'test_metrics.json').write_text(json.dumps({
                'checkpoint_sha256':sha256(run/'best.pt'),'experiment_id':'fixture-experiment',
                'windows':4143,'metrics':{'horizons_minutes':{'15':{'total_vehicles':{'n':1,'mae':1.,'rmse':1.}}}}}))
            np.savez_compressed(run/'validation_graphs.npz',fixed_adjacency=np.eye(3))
            (run/'.env').write_text('DO_NOT_ARCHIVE=fixture')
            (root/'secrets').mkdir()
            (root/'secrets/hf.token').write_text('DO_NOT_ARCHIVE')
            (root/'incoming').mkdir()
            (root/'incoming/pod-binding.json').write_text(json.dumps({'pod_id':'fixture-pod'}))
            with patch.object(launch,'ROOT',root),patch.object(launch,'RUN',run),patch.object(launch,'STATE',state):
                with patch.object(launch,'upload_verified',return_value={'verified':True}) as upload:
                    receipt = launch.final_backup()
                    self.assertTrue(receipt['verified'])
                    self.assertEqual(upload.call_count,2)
            with tarfile.open(root/'final'/launch.NAME/'final-results.tar.gz') as archive:
                names=archive.getnames()
                self.assertIn('run/best.pt',names)
                self.assertIn('run/test_metrics.json',names)
                self.assertIn('run/validation_graphs.npz',names)
                self.assertFalse(any('.env' in name or 'hf.token' in name for name in names))

    def test_final_backup_is_rejected_before_test_completion(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            run = fixture_run(root)
            (run/'status.json').write_text(json.dumps({'state':'complete','test_evaluated':False}))
            (run/'test_metrics.json').write_text('{}')
            with patch.object(launch,'RUN',run),patch.object(launch,'upload_verified') as upload:
                with self.assertRaisesRegex(ValueError,'FINAL_ARTIFACT_IDENTITY_MISMATCH'):
                    launch.final_backup()
                upload.assert_not_called()


if __name__ == '__main__':
    unittest.main()
