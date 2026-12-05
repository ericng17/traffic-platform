"""Graph WaveNet: gated dilated temporal convolutions and learned graph supports.

Adapted from the architecture of Wu et al., IJCAI 2019, and nnzhan/Graph-WaveNet.
See GRAPHWAVENET_LICENSE.txt and GRAPHWAVENET_GUIDE.txt for attribution/adaptations.
"""

import numpy as np
import torch
from torch import nn
from torch.nn import functional as F


def transition_supports(adjacency):
    """Row-normalized forward/reverse weights, including finite zero-degree rows."""
    graph = np.asarray(adjacency, dtype=np.float32)
    if graph.ndim != 2 or graph.shape[0] != graph.shape[1] or not len(graph):
        raise ValueError("EXPECTED_SQUARE_GRAPH")
    if not np.isfinite(graph).all() or (graph < 0).any():
        raise ValueError("INVALID_GRAPH_WEIGHTS")
    result = []
    for matrix in (graph, graph.T):
        degree = matrix.sum(axis=1, keepdims=True)
        result.append(np.divide(matrix, degree, out=np.zeros_like(matrix), where=degree > 0))
    return np.stack(result)


class GraphConvolution(nn.Module):
    def __init__(self, incoming, outgoing, support_count, order=2, dropout=0.3):
        super().__init__()
        self.order, self.dropout = order, dropout
        self.projection = nn.Conv2d(incoming * (1 + support_count * order), outgoing, 1)

    def forward(self, x, supports):
        # A[source, destination], matching the author's ncvl,vw->ncwl contraction.
        terms = [x]
        for adjacency in supports:
            propagated = x
            for _ in range(self.order):
                propagated = torch.einsum("bcnt,nm->bcmt", propagated, adjacency).contiguous()
                terms.append(propagated)
        return F.dropout(self.projection(torch.cat(terms, dim=1)), self.dropout, self.training)


class GraphWaveNet(nn.Module):
    def __init__(
        self, adjacency, history=60, horizon=60, incoming=4, classes=4,
        residual_channels=32, dilation_channels=32, skip_channels=256, end_channels=512,
        blocks=4, layers=4, kernel_size=2, graph_order=2, dropout=0.3,
        adaptive=True, fixed_supports=True, embedding_dim=10,
    ):
        super().__init__()
        supports = transition_supports(adjacency)
        if min(history, horizon, incoming, classes, residual_channels, dilation_channels,
               skip_channels, end_channels, blocks, layers, graph_order, embedding_dim) < 1:
            raise ValueError("MODEL_DIMENSIONS_MUST_BE_POSITIVE")
        if kernel_size < 2 or not 0 <= dropout < 1:
            raise ValueError("INVALID_TEMPORAL_KERNEL_OR_DROPOUT")
        if not (adaptive or fixed_supports):
            raise ValueError("GRAPH_SUPPORT_REQUIRED")
        if blocks * layers < 2:
            raise ValueError("AT_LEAST_TWO_TEMPORAL_LAYERS_REQUIRED")
        self.history, self.horizon, self.incoming, self.classes = history, horizon, incoming, classes
        self.nodes, self.adaptive = supports.shape[-1], adaptive
        self.receptive_field = 1 + blocks * (kernel_size - 1) * (2**layers - 1)
        if self.receptive_field < history:
            raise ValueError("RECEPTIVE_FIELD_SHORTER_THAN_HISTORY")
        self.register_buffer("fixed_adjacency", torch.tensor(supports if fixed_supports else supports[:0]))
        if adaptive:
            self.nodevec1 = nn.Parameter(torch.randn(self.nodes, embedding_dim))
            self.nodevec2 = nn.Parameter(torch.randn(embedding_dim, self.nodes))
        count = len(self.fixed_adjacency) + int(adaptive)
        self.input_projection = nn.Conv2d(incoming, residual_channels, 1)
        self.filters, self.gates, self.skips, self.graph_convs, self.norms = [nn.ModuleList() for _ in range(5)]
        for block in range(blocks):
            for layer in range(layers):
                dilation = 2**layer
                self.filters.append(nn.Conv2d(residual_channels, dilation_channels, (1, kernel_size), dilation=(1, dilation)))
                self.gates.append(nn.Conv2d(residual_channels, dilation_channels, (1, kernel_size), dilation=(1, dilation)))
                self.skips.append(nn.Conv2d(dilation_channels, skip_channels, 1))
                # The terminal residual branch has no path to the output skip sum.
                if block * layers + layer < blocks * layers - 1:
                    self.graph_convs.append(GraphConvolution(dilation_channels, residual_channels, count, graph_order, dropout))
                    self.norms.append(nn.BatchNorm2d(residual_channels))
        self.end_hidden = nn.Conv2d(skip_channels, end_channels, 1)
        self.end_output = nn.Conv2d(end_channels, horizon * classes, 1)

    def adaptive_adjacency(self):
        if not self.adaptive:
            raise ValueError("ADAPTIVE_GRAPH_DISABLED")
        return torch.softmax(torch.relu(self.nodevec1 @ self.nodevec2), dim=1)

    def temporal_features(self, x):
        """Causal features at each surviving timestamp; useful for causality auditing."""
        if x.ndim != 4 or x.shape[1] != self.incoming or x.shape[2] != self.nodes:
            raise ValueError("EXPECTED_B_C_N_T")
        if x.shape[-1] < self.receptive_field:
            x = F.pad(x, (self.receptive_field - x.shape[-1], 0))
        x = self.input_projection(x)
        supports = list(self.fixed_adjacency.unbind())
        if self.adaptive:
            supports.append(self.adaptive_adjacency())
        skip = None
        for i, (filt, gate, projection) in enumerate(zip(self.filters, self.gates, self.skips)):
            residual = x
            gated = torch.tanh(filt(x)) * torch.sigmoid(gate(x))
            addition = projection(gated)
            skip = addition if skip is None else skip[..., -addition.shape[-1]:] + addition
            if i < len(self.graph_convs):
                x = self.norms[i](self.graph_convs[i](gated, supports) + residual[..., -gated.shape[-1]:])
        return skip

    def forward(self, x):
        # Shared dataset contract: B,C,history,N -> B,horizon,N,classes.
        if x.ndim != 4 or tuple(x.shape[1:]) != (self.incoming, self.history, self.nodes):
            raise ValueError("EXPECTED_B_C_HISTORY_N")
        features = self.temporal_features(x.transpose(2, 3))
        output = self.end_output(F.relu(self.end_hidden(F.relu(features[..., -1:]))))
        return output[..., 0].reshape(x.shape[0], self.horizon, self.classes, self.nodes).permute(0, 1, 3, 2).contiguous()
