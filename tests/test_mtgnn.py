"""MTGNN graph semantics, deterministic inference, training recovery and packaging."""

import importlib.util
from pathlib import Path
import zipfile

import numpy as np
import pytest
import yaml

torch = pytest.importorskip("torch")

from test_dstfgcn import experiment as frozen_experiment  # noqa: E402,F401
from traffic_platform.bundles import Bundle, export_bundle  # noqa: E402
from traffic_platform.contracts import digest  # noqa: E402
from traffic_platform.experiments.mtgnn.train import main  # noqa: E402
from traffic_platform.experiments.mtgnn.engine import source_hashes  # noqa: E402
from traffic_platform.fixtures import make_fixture  # noqa: E402
from traffic_platform.models.mtgnn import MTGNN  # noqa: E402
from traffic_platform.training.common import read_json, sha256  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def experiment(frozen_experiment, tmp_path):  # noqa: F811
    data, base = frozen_experiment
    old = yaml.safe_load(base.read_text())
    config = yaml.safe_load((ROOT/"config/experiments/mtgnn-28.yaml").read_text())
    for name in ("dataset_id","graph_id","expected_nodes","history","horizon","report_horizons","batch_size","epochs"):
        config[name] = old[name]
    config.update(conv_channels=4,residual_channels=4,skip_channels=8,end_channels=8,
                  subgraph_size=2,node_dim=4,layers=1)
    path = tmp_path/"mtgnn.yaml"
    path.write_text(yaml.safe_dump(config))
    return data,path


def command(experiment, *args):
    data, config = experiment
    main([str(args[0]),"--data",str(data),"--config",str(config),*map(str,args[1:])])


def checkpoint(path):
    return torch.load(path,map_location="cpu",weights_only=True)


@pytest.mark.parametrize("learned",[True,False])
def test_shape_28_nodes_four_classes_and_finite_gradients(learned):
    torch.set_num_threads(2)
    torch.manual_seed(42)
    a = np.ones((28,28),np.float32)-np.eye(28,dtype=np.float32)
    model = MTGNN(a,learned_graph=learned,conv_channels=4,residual_channels=4,skip_channels=8,
                  end_channels=8,node_dim=4,subgraph_size=4,layers=2,dropout=.1)
    x = torch.randn(2,4,60,28,requires_grad=True)
    y = model(x)
    assert y.shape == (2,60,28,4)
    y.square().mean().backward()
    assert torch.isfinite(x.grad).all()
    active = [p.grad for p in model.parameters() if p.grad is not None]
    assert active and all(torch.isfinite(g).all() for g in active)


def test_eval_graph_is_static_directed_sparse_and_does_not_consume_rng():
    torch.manual_seed(42)
    model = MTGNN(np.eye(28,dtype=np.float32),subgraph_size=4).eval()
    x = torch.randn(1,4,60,28)
    rng = torch.random.get_rng_state()
    a = model.graph_diagnostics()["active_adjacency"]
    first, second = model(x), model(x)
    assert torch.equal(first,second) and torch.equal(rng,torch.random.get_rng_state())
    assert a.shape == (28,28) and (a >= 0).all()
    assert torch.equal(a*a.T,torch.zeros_like(a))
    assert (torch.count_nonzero(a,dim=1) <= 4).all()
    for name in ("forward_support","reverse_support"):
        value = model.graph_diagnostics()[name]
        torch.testing.assert_close(value.sum(1),torch.ones(28))
    assert torch.equal(model.graph_diagnostics(x)["active_adjacency"],model.graph_diagnostics(x+2)["active_adjacency"])


@pytest.mark.parametrize("learned",[True,False])
def test_walking_prior_role_and_registered_device_buffers(learned):
    a = np.ones((3,3),np.float32)-np.eye(3,dtype=np.float32)
    model = MTGNN(a,history=6,horizon=3,learned_graph=learned,subgraph_size=2,
                  conv_channels=4,residual_channels=4,node_dim=4,skip_channels=8,end_channels=8,layers=1).eval()
    x = torch.randn(2,4,6,3)
    before = model(x)
    model.core.predefined_A.zero_()
    after = model(x)
    assert torch.equal(before,after) if learned else not torch.equal(before,after)
    model.to(dtype=torch.float64)
    assert model(x.double()).dtype == torch.float64
    assert model.core.predefined_A.dtype == torch.float64 and model.node_index.dtype == torch.int64


def test_resume_matches_uninterrupted_including_noisy_training_graph(experiment,tmp_path):
    full, interrupted, resumed = [tmp_path/name for name in ("full","interrupted","resumed")]
    base = ("--device","cpu","--smoke","--epochs",2)
    command(experiment,"train",*base,"--output",full)
    command(experiment,"train",*base,"--output",interrupted,"--stop-after-epochs",1,"--backup-dir",tmp_path/"backup")
    identity = read_json(interrupted/"run.json")["experiment_id"]
    command(experiment,"train",*base,"--output",resumed,"--resume",tmp_path/"backup"/identity/"last.pt")
    a,b = checkpoint(full/"last.pt"),checkpoint(resumed/"last.pt")
    assert a["global_step"] == b["global_step"] == 4
    for key in a["model"]:
        assert torch.equal(a["model"][key],b["model"][key]),key
    assert not read_json(resumed/"status.json")["test_evaluated"]
    with np.load(resumed/"validation_graphs.npz",allow_pickle=False) as graphs:
        assert str(graphs["checkpoint_sha256"]) == sha256(resumed/"best.pt")
        assert graphs["node_ids"].shape == (3,) and bool(graphs["learned_graph"])
    checksum = sha256(resumed/"last.pt")
    with pytest.raises(ValueError,match="CONFIG_CHANGED"):
        command(experiment,"train",*base,"--seed",123,"--output",resumed,"--resume",resumed/"last.pt")
    assert sha256(resumed/"last.pt") == checksum


def test_frozen_best_test_gate_and_cached_metrics(experiment,tmp_path):
    run = tmp_path/"run"
    command(experiment,"train","--device","cpu","--allow-cpu-full","--stop-after-epochs",1,"--output",run)
    args = ["evaluate","--data",str(experiment[0]),"--run",str(run),"--device","cpu"]
    with pytest.raises(ValueError,match="TRAINING_INCOMPLETE"):
        main(args)
    command(experiment,"train","--device","cpu","--allow-cpu-full","--output",run,"--resume",run/"last.pt")
    main(args)
    payload = (run/"test_metrics.json").read_bytes()
    main(args)
    assert (run/"test_metrics.json").read_bytes() == payload
    assert read_json(run/"test_metrics.json")["checkpoint_sha256"] == sha256(run/"best.pt")
    with pytest.raises(ValueError,match="SMOKE_CANNOT_SCORE_TEST"):
        command(experiment,"train","--device","cpu","--smoke","--evaluate-test","--output",tmp_path/"smoke")
    with pytest.raises(ValueError,match="REQUIRES_GPU"):
        command(experiment,"train","--device","cpu","--output",tmp_path/"no-gpu")


def test_preflight_and_package_allowlist(experiment,tmp_path):
    report = tmp_path/"preflight.json"
    command(experiment,"preflight","--device","cpu","--steps",1,"--output",report)
    assert read_json(report)["output_shape"] == [8,3,3,4]
    assert read_json(report)["gpu_checked"] is False
    prepared,zip_path = tmp_path/"prepared",tmp_path/"gpu.zip"
    command(experiment,"prepare","--output",prepared)
    command(experiment,"prepare","--output",prepared)
    (prepared/".env").write_text("EXCLUDE=1")
    main(["package","--prepared",str(prepared),"--output",str(zip_path)])
    with zipfile.ZipFile(zip_path) as z:
        names = z.namelist()
        assert not any(".env" in p or p.endswith(".pt") for p in names)
        assert "src/traffic_platform/models/mtgnn_vendor/LICENSE" in names
        assert "training/mtgnn/gpu_workflow.py" in names
        z.extractall(tmp_path/"unpacked")
    from traffic_platform.experiments.mtgnn.packaging import verify_files
    manifest = read_json(tmp_path/"unpacked/PACKAGE_MANIFEST.json")
    verify_files(tmp_path/"unpacked",manifest["files"])
    (tmp_path/"unpacked/dataset/dataset.npz").write_bytes(b"tampered")
    with pytest.raises(ValueError,match="CHECKSUM_MISMATCH"):
        verify_files(tmp_path/"unpacked",manifest["files"])


def test_bundle_predict_is_repeatable_and_tracks_vendor_sources(tmp_path,monkeypatch):
    make_fixture(tmp_path,nodes=28,kind="mtgnn",clock=1800000000)
    with pytest.raises(ValueError,match="CANNOT_BE_DEPLOYED"):
        export_bundle(tmp_path/"dataset",tmp_path/"fixture.pt","mtgnn","fixture",tmp_path/"deny")
    bundle = Bundle(tmp_path/"bundle",allow_fixture=True)
    state = bundle.bootstrap
    a,_,_ = bundle.predict(state["window"],state["quality"])
    b,_,_ = bundle.predict(state["window"],state["quality"])
    assert np.array_equal(a,b) and a.shape == (3,28,4)
    assert bundle.manifest["reference_graph_role"] == "cohort_prior_only"
    assert "mtgnn_vendor/net.py" in bundle.manifest["source_hashes"]
    from traffic_platform import bundles
    original = bundles.sha256_file
    monkeypatch.setattr(bundles,"sha256_file",lambda p: "0"*64 if str(p).endswith("mtgnn_vendor/net.py") else original(p))
    with pytest.raises(ValueError,match="IMPLEMENTATION_CHANGED"):
        Bundle(tmp_path/"bundle",allow_fixture=True)


def test_bundle_source_path_cannot_escape_models_directory(tmp_path):
    make_fixture(tmp_path,nodes=3,kind="mtgnn",clock=1800000000)
    path = tmp_path/"bundle/bundle.json"
    manifest = read_json(path)
    manifest["source_hashes"]["../contracts.py"] = "0"*64
    manifest["model_id"] = digest({k:v for k,v in manifest.items() if k != "model_id"})
    import json
    path.write_text(json.dumps(manifest))
    with pytest.raises(ValueError,match="IMPLEMENTATION_CHANGED"):
        Bundle(tmp_path/"bundle",allow_fixture=True)


def workflow_module():
    spec = importlib.util.spec_from_file_location("mtgnn_gpu_workflow",ROOT/"training/mtgnn/gpu_workflow.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_workflow_final_archive_and_guard_before_test_completion(experiment,tmp_path,monkeypatch):
    from argparse import Namespace
    import json
    import tarfile
    module = workflow_module()
    run,state = tmp_path/"run",tmp_path/"state"
    state.mkdir()
    (state/"train.log").write_text("fixture training log")
    command(experiment,"train","--device","cpu","--allow-cpu-full","--epochs",1,"--output",run)
    args = Namespace(run_name="fixture-mtgnn",repo="fixture",token_file=tmp_path/"not-read",hf_bin=tmp_path/"hf")
    monkeypatch.setattr(module,"ROOT",tmp_path)
    test_args = ["evaluate","--data",str(experiment[0]),"--run",str(run),"--device","cpu"]
    # A result file alone cannot bypass the status flag.
    (run/"test_metrics.json").write_text('{}')
    (tmp_path/"preparation.json").write_text(json.dumps({"windows":{"test":1}}))
    with pytest.raises(ValueError,match="FINAL_ARTIFACT_IDENTITY_MISMATCH"):
        module.final_backup(run,state,args)
    (run/"test_metrics.json").unlink()
    main(test_args)
    (run/"evaluation.log").write_text("fixture frozen-best evaluation completed")
    n = read_json(run/"test_metrics.json")["windows"]
    (tmp_path/"preparation.json").write_text(json.dumps({"windows":{"test":n}}))
    (run/".env").write_text("MUST_NOT_BE_PACKAGED=1")
    uploads = []
    def upload(folder,prefix,*unused):
        uploads.append(prefix)
        return {"verified":True}
    monkeypatch.setattr(module,"upload_verified",upload)
    receipt = module.final_backup(run,state,args)
    assert receipt["verified"] and len(uploads) == 2
    with tarfile.open(tmp_path/"final/fixture-mtgnn/final-results.tar.gz") as tar:
        assert "run/best.pt" in tar.getnames()
        assert "run/validation_graphs.npz" in tar.getnames()
        assert not any(".env" in name or "token" in name for name in tar.getnames())


def test_workflow_blocks_unbound_stop_before_api_request(monkeypatch):
    module = workflow_module()
    monkeypatch.setattr(module.Path,"read_bytes",lambda path:b"RUNPOD_POD_ID=actual\0RUNPOD_API_KEY=fixture\0")
    requested = []
    monkeypatch.setattr(module.urllib.request,"urlopen",lambda *args,**kwargs:requested.append(args))
    with pytest.raises(ValueError,match="POD_IDENTITY_MISMATCH"):
        module.bound_pod("different",stop=True)
    assert requested == []


def test_existing_dstfgcn_training_fingerprint_is_unchanged():
    from traffic_platform.training.engine import source_hashes as dstfgcn_hashes
    baseline = read_json(ROOT/"docs/experiments/dstfgcn-readiness.json")
    # Isolated MTGNN modules must not invalidate trained DSTFGCN checkpoints.
    assert dstfgcn_hashes() == baseline["source_sha256"]
    assert "src/traffic_platform/models/mtgnn_vendor/net.py" in source_hashes()
