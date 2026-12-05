import hashlib
import json

import numpy as np
import pytest

torch = pytest.importorskip("torch")

from traffic_platform.bundles import Bundle  # noqa: E402
from traffic_platform.fixtures import make_fixture  # noqa: E402


@pytest.mark.parametrize("nodes", [28, 144])
@pytest.mark.parametrize("kind", ["stgcn", "dcrnn", "graphwavenet"])
def test_all_model_adapters_and_node_orders(tmp_path, nodes, kind):
    make_fixture(tmp_path, nodes, kind, clock=1800000000)
    with pytest.raises(ValueError, match="FIXTURE"):
        Bundle(tmp_path / "bundle")
    bundle = Bundle(tmp_path / "bundle", allow_fixture=True)
    state = bundle.bootstrap
    counts, checksum, tensor = bundle.predict(state["window"], state["quality"])
    assert counts.shape == (3, nodes, 4) and np.isfinite(counts).all() and (counts >= 0).all()
    assert bundle.manifest["node_ids"] == [f"camera-{i:03d}" for i in range(1, nodes + 1)]
    assert checksum == hashlib.sha256(tensor.tobytes()).hexdigest()
    with torch.inference_mode():
        reference = bundle.model(torch.from_numpy(tensor)).numpy()[0]
    expected = np.maximum(0, reference * bundle.arrays["std"] + bundle.arrays["mean"])
    np.testing.assert_allclose(counts, expected)
    with pytest.raises(ValueError, match="MISMATCH"):
        bundle.predict(np.zeros((12, nodes + 1, 4)), np.zeros((12, nodes + 1, 2)))


def test_tampered_graph_and_weights_fail_closed(tmp_path):
    make_fixture(tmp_path, 3, clock=1800000000)
    path = tmp_path / "bundle" / "model.pt"
    path.write_bytes(path.read_bytes() + b"changed")
    with pytest.raises(ValueError, match="ARTIFACT_CHECKSUM"):
        Bundle(tmp_path / "bundle", allow_fixture=True)
    manifest_path = tmp_path / "bundle" / "bundle.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["node_ids"] = list(reversed(manifest["node_ids"]))
    manifest_path.write_text(json.dumps(manifest))
    with pytest.raises(ValueError, match="MANIFEST_CHECKSUM"):
        Bundle(tmp_path / "bundle", allow_fixture=True)
