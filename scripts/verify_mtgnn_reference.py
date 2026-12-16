"""Verify MTGNN forward/input gradients against the pinned author code on CPU."""

import argparse
from pathlib import Path
import sys

import numpy as np
import torch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from traffic_platform.models.mtgnn import MTGNN  # noqa: E402
from traffic_platform.training.common import read_json, sha256, write_json  # noqa: E402


def verify(reference, output):
    provenance = read_json(ROOT / "training/mtgnn/upstream.json")
    for name in ("net.py", "layer.py"):
        if sha256(reference / name) != provenance["files"][name]:
            raise ValueError("REFERENCE_SOURCE_CHECKSUM_MISMATCH")
    sys.path.insert(0, str(reference))
    from net import gtnet
    torch.set_num_threads(2)
    rng = np.random.default_rng(42)
    a = rng.random((28, 28), dtype=np.float32)
    results = []
    for learned in (False, True):
        torch.manual_seed(42)
        author = gtnet(True, learned, 2, 28, "cpu", predefined_A=torch.from_numpy(a),
                       dropout=0, subgraph_size=4, node_dim=4, dilation_exponential=1,
                       conv_channels=4, residual_channels=4, skip_channels=8, end_channels=8,
                       seq_length=12, in_dim=2, out_dim=12, layers=2)
        ours = MTGNN(a, history=12, horizon=12, incoming=2, classes=1, learned_graph=learned,
                      graph_depth=2, subgraph_size=4, node_dim=4, conv_channels=4,
                      residual_channels=4, skip_channels=8, end_channels=8, layers=2, dropout=0)
        state = ours.state_dict()
        for key, value in author.state_dict().items():
            state["core."+key] = value
        ours.load_state_dict(state)
        # No dropout; train mode makes learned top-k use the same original noise.
        author.train()
        ours.train()
        x = torch.randn(2, 2, 12, 28, requires_grad=True)
        y = x.detach().clone().requires_grad_()
        generator = torch.random.get_rng_state()
        expected = author(x.transpose(2, 3)).squeeze(-1).unsqueeze(-1)
        torch.random.set_rng_state(generator)
        actual = ours(y)
        expected.square().sum().backward()
        actual.square().sum().backward()
        forward = float((expected-actual).abs().max().detach())
        gradient = float((x.grad-y.grad).abs().max())
        torch.testing.assert_close(actual, expected, rtol=1e-5, atol=1e-6)
        torch.testing.assert_close(y.grad, x.grad, rtol=1e-4, atol=1e-6)
        results.append({"learned_graph":learned,"forward_max_abs_error":forward,
                        "input_gradient_max_abs_error":gradient})
    report = {"passed":True,"commit":provenance["commit"],"device":"cpu",
              "torch":str(torch.__version__),"reference_dimensions":"12 steps, 2 input features, 1 target",
              "cases":results,"note":"Same weights/RNG; eval determinism adaptation is tested separately."}
    write_json(output, report)
    print(report)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--reference",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    args = p.parse_args()
    verify(args.reference,args.output)
