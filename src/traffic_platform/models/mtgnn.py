"""MTGNN adapter for minute counts; MIT author backbone and stable inference graph.

Wu et al., Connecting the Dots, KDD 2020; see mtgnn_vendor/LICENSE and experiment guide.
Author backbone tensors use B,C,N,T; platform tensors use B,C,T,N.
"""

import numpy as np
import torch
from torch import nn

from .mtgnn_vendor.layer import graph_constructor
from .mtgnn_vendor.net import gtnet


class StableGraphConstructor(graph_constructor):
    """Retain author's noisy training top-k; remove random edge changes in eval."""

    def forward(self, idx):
        adjacency = self.fullA(idx)
        if self.training:
            selected = (adjacency + torch.rand_like(adjacency) * .01).topk(self.k, dim=1).indices
        else:
            # Stable index order breaks exact score ties reproducibly on CPU/CUDA.
            selected = torch.argsort(adjacency, dim=1, descending=True, stable=True)[:, :self.k]
        mask = torch.zeros_like(adjacency).scatter_(1, selected, 1)
        return adjacency * mask


class MTGNN(nn.Module):
    def __init__(self, adjacency, history=60, horizon=60, incoming=4, classes=4,
                 learned_graph=True, graph_depth=2, subgraph_size=20, node_dim=40,
                 dilation_exponential=1, conv_channels=32, residual_channels=32,
                 skip_channels=64, end_channels=128, layers=3, propagation_alpha=.05,
                 tanh_alpha=3., layer_norm_affine=True, dropout=.3):
        super().__init__()
        a = torch.as_tensor(np.asarray(adjacency), dtype=torch.float32)
        if a.ndim != 2 or a.shape[0] != a.shape[1] or not torch.isfinite(a).all() or (a < 0).any():
            raise ValueError("INVALID_MTGNN_ADJACENCY")
        dims = (history, horizon, incoming, classes, graph_depth, subgraph_size, node_dim,
                dilation_exponential, conv_channels, residual_channels, skip_channels, end_channels, layers)
        if any(type(v) is not int or v <= 0 for v in dims) or conv_channels % 4:
            raise ValueError("INVALID_MTGNN_DIMENSIONS: conv_channels must be divisible by four")
        if subgraph_size > len(a) or not 0 <= dropout < 1 or not 0 <= propagation_alpha <= 1:
            raise ValueError("INVALID_MTGNN_GRAPH_OR_DROPOUT")
        if type(learned_graph) is not bool or type(layer_norm_affine) is not bool or not np.isfinite(tanh_alpha) or tanh_alpha <= 0:
            raise ValueError("INVALID_MTGNN_OPTIONS")
        self.history, self.horizon, self.classes = history, horizon, classes
        self.nodes, self.incoming, self.learned_graph = len(a), incoming, learned_graph
        self.register_buffer("node_index", torch.arange(len(a)))
        self.core = gtnet(True, learned_graph, graph_depth, len(a), "cpu", predefined_A=a,
                          dropout=dropout, subgraph_size=subgraph_size, node_dim=node_dim,
                          dilation_exponential=dilation_exponential, conv_channels=conv_channels,
                          residual_channels=residual_channels, skip_channels=skip_channels,
                          end_channels=end_channels, seq_length=history, in_dim=incoming,
                          out_dim=horizon * classes, layers=layers, propalpha=propagation_alpha,
                          tanhalpha=tanh_alpha, layer_norm_affline=layer_norm_affine)
        # The upstream plain tensor fields do not follow .to(cuda); register prior
        # and always supply a registered index tensor to the author's forward.
        del self.core.predefined_A
        self.core.register_buffer("predefined_A", a.clone())
        self.core.gc = StableGraphConstructor(len(a), subgraph_size, node_dim, "cpu", alpha=tanh_alpha)

    @property
    def receptive_field(self):
        return self.core.receptive_field

    def forward(self, x, time_index=None):
        # time_index is protocol context from the shared dataset loader; MTGNN
        # does not consume calendar features in this four-variable experiment.
        if x.ndim != 4 or x.shape[1:] != (self.incoming, self.history, self.nodes):
            raise ValueError("MTGNN_INPUT_SHAPE_MISMATCH")
        y = self.core(x.transpose(2, 3), idx=self.node_index)
        return y.squeeze(-1).reshape(len(x), self.horizon, self.classes, self.nodes).transpose(2, 3)

    @torch.no_grad()
    def graph_diagnostics(self, x=None, time_index=None):
        if self.training:
            raise ValueError("GRAPH_DIAGNOSTICS_REQUIRE_EVAL_MODE")
        adjacency = self.core.gc(self.node_index) if self.learned_graph else self.core.predefined_A
        def support(value):
            value = value + torch.eye(self.nodes, device=value.device, dtype=value.dtype)
            return value / value.sum(dim=1, keepdim=True)
        return {"reference_walking_adjacency": self.core.predefined_A,
                "active_adjacency": adjacency, "forward_support": support(adjacency),
                "reverse_support": support(adjacency.T), "node_index": self.node_index}
