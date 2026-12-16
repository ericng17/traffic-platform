"""Compare our original-size forward/backward with a separately fetched author checkout.

Upstream source is not distributed with traffic-platform. Fetch the pinned three
model/*.py files to --reference first; see the experiment guide.
"""

import argparse
import json
from pathlib import Path
import sys

import numpy as np
import torch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from traffic_platform.models.dstfgcn import DSTFGCN  # noqa: E402
from traffic_platform.training.common import read_json, sha256, write_json  # noqa: E402


def verify(reference, output):
    root = Path(__file__).resolve().parents[1]
    provenance = read_json(root / "training/dstfgcn_upstream.json")
    for name, expected in provenance["files"].items():
        if sha256(reference / name) != expected:
            raise ValueError("REFERENCE_SOURCE_CHECKSUM_MISMATCH: " + name)
    sys.path.insert(0, str(reference))
    from model.DSTFGCN import DSTFGCN as Author
    torch.set_num_threads(2)
    torch.manual_seed(42)
    rng = np.random.default_rng(42)
    adjacency = rng.random((28, 28), dtype=np.float32)
    adjacency = (adjacency + adjacency.T) / 2
    config = {"drop": 0., "layers": 2, "num_nodes": 28, "hidden_dimension": 4,
              "embedding_dimension": 2, "N_t": 2016, "temporal_dim": [2, 2, 2, 2],
              "input_dim": 1, "output_dim": 12}
    author = Author("cpu", config, adjacency, 8).eval()
    ours = DSTFGCN(adjacency, history=12, horizon=12, incoming=1, classes=1,
                   hidden=4, layers=2, embedding_dim=2, temporal_dims=[2]*4,
                   calendar_slots=2016, skip_channels=8, dropout=0).eval()
    mapping = [("start_conv.", "input_projection."), ("end_conv_1.", "output_hidden."),
               ("end_conv_2.", "output_head."), ("result_fuse.", "fusions."),
               ("skip_convs.", "skips."), ("bn.", "normalizations."),
               ("layer_ST_block.", "specific."), ("ST_block.", "shared."),
               (".linear.", ".direct."), (".spatial_block.spatial_graph.w.", ".spatial.summarizer."),
               (".temporal_block.tcn.filter_convs.", ".temporal.filter."),
               (".temporal_block.tcn.gate_convs.", ".temporal.gate."),
               (".temporal_block.temporal_graph_generator.nodetime", ".temporal.clock_embedding.weight"),
               (".temporal_block.temporal_graph_generator.nodenum", ".temporal.node_embedding.weight"),
               (".temporal_block.temporal_graph_generator.timevec1", ".temporal.left"),
               (".temporal_block.temporal_graph_generator.timevec2", ".temporal.right"),
               (".temporal_block.temporal_graph_generator.k", ".temporal.core")]
    state = ours.state_dict()
    mapped = set()
    for key, value in author.state_dict().items():
        if key.startswith("residual_convs."):
            continue  # Unused in the author's forward pass.
        for old, new in mapping:
            key = key.replace(old, new)
        if key not in state:
            raise ValueError("UNMAPPED_AUTHOR_PARAMETER: " + key)
        state[key] = value
        mapped.add(key)
    if mapped != set(state) - {"raw_adjacency", "support"}:
        raise ValueError("INCOMPLETE_PARAMETER_MAPPING")
    ours.load_state_dict(state)
    x = torch.randn(2, 1, 12, 28, requires_grad=True)
    y = x.detach().clone().requires_grad_()
    t = torch.tensor([12, 2000])
    a = author(x.transpose(2, 3), t).squeeze(-1).unsqueeze(-1)
    b = ours(y, t)
    a.square().sum().backward()
    b.square().sum().backward()
    forward = float((a - b).abs().max().detach())
    gradient = float((x.grad - y.grad).abs().max())
    if not torch.allclose(a, b, atol=1e-6, rtol=1e-5) or not torch.allclose(x.grad, y.grad, atol=1e-5, rtol=1e-4):
        raise AssertionError("REFERENCE_PARITY_FAILED")
    report = {"passed": True, "commit": provenance["commit"], "device": "cpu",
              "forward_max_abs_error": forward, "input_gradient_max_abs_error": gradient,
              "mapped_state_entries": len(mapped), "torch": str(torch.__version__),
              "note": "Original 12-step/single-target dimensions; parameter mapping; not forecast quality."}
    write_json(output, report)
    print(json.dumps(report))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--reference", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    args = p.parse_args()
    verify(args.reference, args.output)
