"""DSTFGCN architecture, adapted to minute traffic counts and multiple targets.

Reference: Pan et al., Neural Networks 201 (2026), 108989.
Architecture provenance and adaptations: docs/experiments/DSTFGCN_28.md.
Tensors inside blocks use B,C,N,T; the platform interface uses B,C,T,N.
"""

import numpy as np
import torch
from torch import nn
from torch.nn import functional as F


def calendar_index(clock):
    """Monday=0, VN local minute of week at the final observed minute midpoint."""
    clock = np.asarray(clock)
    if clock.dtype.kind not in "iu" or np.any(clock % 60):
        raise ValueError("ORIGIN_MUST_BE_INTEGER_UTC_MINUTE_END")
    local = clock.astype(np.int64) + 7 * 3600 - 30
    return (((local // 86400 + 3) % 7) * 1440 + (local % 86400) // 60).astype(np.int64)


def diffusion_support(adjacency):
    a = torch.as_tensor(np.asarray(adjacency), dtype=torch.float32)
    if a.ndim != 2 or a.shape[0] != a.shape[1] or not torch.isfinite(a).all() or (a < 0).any():
        raise ValueError("INVALID_ADJACENCY")
    a = a + torch.eye(len(a))
    return a / a.sum(dim=1, keepdim=True)


class DynamicSpatial(nn.Module):
    def __init__(self, hidden, embedding, dropout):
        super().__init__()
        self.summarizer = nn.Conv2d(hidden, embedding, 1)
        self.scale, self.dropout = hidden ** -.5, dropout

    def graph(self, x):
        weights = self.summarizer(x).softmax(dim=-1)
        summary = torch.einsum("bcnt,bent->bcen", x, weights).mean(dim=2)
        return F.relu(summary.transpose(1, 2) @ summary * self.scale).softmax(dim=-1)

    def forward(self, x, support):
        x = torch.einsum("bcnt,nm->bcmt", x, support)
        graph = self.graph(x)
        return F.dropout(torch.einsum("bcnt,bnm->bcmt", x, graph), self.dropout, self.training)


class NodeTemporal(nn.Module):
    def __init__(self, nodes, history, hidden, dims, slots, dropout):
        super().__init__()
        a, b, c, d = dims
        self.clock_embedding = nn.Embedding(slots, a)
        self.node_embedding = nn.Embedding(nodes, b)
        self.left = nn.Parameter(torch.randn(history, c))
        self.right = nn.Parameter(torch.randn(history, d))
        self.core = nn.Parameter(torch.randn(a, b, c, d))
        self.filter = nn.Conv2d(hidden, hidden, (1, 2))
        self.gate = nn.Conv2d(hidden, hidden, (1, 2))
        self.dropout = dropout

    def graph(self, time):
        # Sequential contractions preserve the author's numerical operation order.
        a = torch.einsum("bd,defg->befg", self.clock_embedding(time), self.core)
        a = torch.einsum("ne,befg->bnfg", self.node_embedding.weight, a)
        a = torch.einsum("tf,bnfg->bntg", self.left, a)
        a = torch.einsum("sg,bntg->bnts", self.right, a)
        return F.relu(a).softmax(dim=-1)

    def forward(self, x, time):
        padded = F.pad(x, (1, 0, 0, 0))
        x = self.filter(padded).tanh() * self.gate(padded).sigmoid()
        x = torch.einsum("bcnt,bnts->bcns", x, self.graph(time))
        return F.dropout(x, self.dropout, self.training)


class FusionBlock(nn.Module):
    def __init__(self, nodes, history, hidden, embedding, dims, slots, dropout):
        super().__init__()
        self.direct = nn.Conv2d(hidden, hidden, 1)
        self.spatial = DynamicSpatial(hidden, embedding, dropout)
        self.temporal = NodeTemporal(nodes, history, hidden, dims, slots, dropout)

    def forward(self, x, time, support):
        return torch.cat((self.direct(x), self.spatial(x, support), self.temporal(x, time)), dim=1)


class DSTFGCN(nn.Module):
    def __init__(self, adjacency, history=60, horizon=60, incoming=4, classes=4,
                 hidden=48, layers=6, embedding_dim=10, temporal_dims=(10, 10, 4, 4),
                 calendar_slots=10080, skip_channels=384, dropout=.2):
        super().__init__()
        dims = (history, horizon, incoming, classes, hidden, layers, embedding_dim, calendar_slots,
                skip_channels, *temporal_dims)
        if len(temporal_dims) != 4 or any(int(v) != v or v <= 0 for v in dims) or not 0 <= dropout < 1:
            raise ValueError("INVALID_DSTFGCN_DIMENSIONS")
        self.history, self.horizon, self.classes = history, horizon, classes
        self.incoming, self.slots = incoming, calendar_slots
        self.register_buffer("raw_adjacency", torch.as_tensor(np.asarray(adjacency), dtype=torch.float32))
        self.register_buffer("support", diffusion_support(adjacency))
        self.nodes = len(self.support)
        self.input_projection = nn.Conv2d(incoming, hidden, 1)
        args = (self.nodes, history, hidden, embedding_dim, temporal_dims, calendar_slots, dropout)
        self.shared = FusionBlock(*args)
        self.specific = nn.ModuleList(FusionBlock(*args) for _ in range(layers))
        self.fusions = nn.ModuleList(nn.Conv2d(6 * hidden, hidden, 1) for _ in range(layers))
        self.normalizations = nn.ModuleList(nn.BatchNorm2d(hidden) for _ in range(layers))
        self.skips = nn.ModuleList(nn.Conv2d(hidden, skip_channels, 1) for _ in range(layers))
        self.output_hidden = nn.Conv2d(skip_channels, hidden, 1)
        self.output_head = nn.Conv2d(history * hidden, horizon * classes, 1)

    def forward(self, x, time_index):
        if x.ndim != 4 or x.shape[1:] != (self.incoming, self.history, self.nodes):
            raise ValueError("DSTFGCN_INPUT_SHAPE_MISMATCH")
        if time_index is None or time_index.dtype != torch.long or time_index.shape != (len(x),):
            raise ValueError("DSTFGCN_REQUIRES_CALENDAR_INDEX")
        if (time_index < 0).any() or (time_index >= self.slots).any():
            raise ValueError("CALENDAR_INDEX_OUT_OF_RANGE")
        x = self.input_projection(x.transpose(2, 3))
        skip = 0
        for individual, fuse, norm, project in zip(self.specific, self.fusions, self.normalizations, self.skips):
            fused = torch.cat((self.shared(x, time_index, self.support), individual(x, time_index, self.support)), 1)
            x = norm(fuse(F.relu(fused)) + x)
            skip = skip + project(x)
        x = F.relu(self.output_hidden(F.relu(skip))).transpose(2, 3)
        x = x.reshape(len(x), -1, self.nodes, 1)
        return self.output_head(x).reshape(len(x), self.horizon, self.classes, self.nodes).transpose(2, 3)

    @torch.no_grad()
    def graph_diagnostics(self, x, time_index):
        x = self.input_projection(x.transpose(2, 3))
        diffused = torch.einsum("bcnt,nm->bcmt", x, self.support)
        return {"fixed_adjacency": self.raw_adjacency, "diffusion_support": self.support,
                "shared_first_spatial": self.shared.spatial.graph(diffused),
                "shared_first_temporal": self.shared.temporal.graph(time_index)}
