"""STGCN(Cheb): temporal GLU -> spectral graph conv -> temporal ReLU blocks.

Reference: Yu, Yin, Zhu, IJCAI 2018. Adaptations: four vehicle classes, direct
multi-horizon head, channel-only LayerNorm to keep A=I free of cross-node mixing.
"""

import numpy as np
import torch
from torch import nn
from torch.nn import functional as F


def chebyshev_supports(adjacency, order=3):
    a = np.asarray(adjacency, dtype=np.float64)
    if (
        a.ndim != 2
        or a.shape[0] != a.shape[1]
        or not np.isfinite(a).all()
        or np.any(a < 0)
        or not np.allclose(a, a.T)
    ):
        raise ValueError("REQUIRE_SYMMETRIC_NONNEGATIVE_GRAPH")
    if order < 1:
        raise ValueError("INVALID_GRAPH_ORDER")
    eye = np.eye(len(a))
    # Explicitly handle identity/no inter-node edges: lambda_max would be zero.
    off_diagonal = a.copy()
    np.fill_diagonal(off_diagonal, 0)
    if not np.any(off_diagonal):
        return np.repeat(eye[None], order, axis=0).astype(np.float32)
    degree = a.sum(axis=1)
    inv = np.divide(1.0, np.sqrt(degree), out=np.zeros_like(degree), where=degree > 0)
    lap = eye - inv[:, None] * a * inv[None, :]
    lap[degree == 0, degree == 0] = 0
    largest = float(np.linalg.eigvalsh(lap).max())
    scaled = 2 * lap / largest - eye
    supports = [eye]
    if order > 1:
        supports.append(scaled)
    for _ in range(2, order):
        supports.append(2 * scaled @ supports[-1] - supports[-2])
    return np.stack(supports).astype(np.float32)


class Align(nn.Module):
    def __init__(self, incoming, outgoing):
        super().__init__()
        self.outgoing = outgoing
        self.projection = (
            nn.Conv2d(incoming, outgoing, 1, bias=False) if incoming > outgoing else nn.Identity()
        )

    def forward(self, x):
        x = self.projection(x)
        if x.shape[1] < self.outgoing:
            x = torch.cat([x, x.new_zeros(x.shape[0], self.outgoing - x.shape[1], *x.shape[2:])], dim=1)
        return x


class Temporal(nn.Module):
    def __init__(self, incoming, outgoing, kernel, glu):
        super().__init__()
        self.kernel, self.glu = kernel, glu
        self.align = Align(incoming, outgoing)
        self.conv = nn.Conv2d(incoming, outgoing * (2 if glu else 1), (kernel, 1))

    def forward(self, x):
        residual = self.align(x)[:, :, self.kernel - 1 :]
        z = self.conv(x)
        if self.glu:
            p, q = z.chunk(2, dim=1)
            return (p + residual) * torch.sigmoid(q)
        return F.relu(z + residual)


class GraphConv(nn.Module):
    def __init__(self, incoming, outgoing, supports):
        super().__init__()
        self.register_buffer("supports", torch.as_tensor(supports))
        self.weight = nn.Parameter(torch.empty(len(supports), incoming, outgoing))
        self.bias = nn.Parameter(torch.zeros(outgoing))
        self.align = Align(incoming, outgoing)
        nn.init.xavier_uniform_(self.weight)

    def forward(self, x):
        propagated = torch.einsum("knm,bctm->bkctn", self.supports, x)
        z = torch.einsum("bkctn,kco->botn", propagated, self.weight)
        return F.relu(z + self.bias[None, :, None, None] + self.align(x))


class NodeNorm(nn.Module):
    def __init__(self, channels):
        super().__init__()
        self.norm = nn.LayerNorm(channels)

    def forward(self, x):
        return self.norm(x.permute(0, 2, 3, 1)).permute(0, 3, 1, 2).contiguous()


class Block(nn.Module):
    def __init__(self, incoming, channels, kernel, supports, dropout):
        super().__init__()
        middle, outgoing = channels
        self.temporal_in = Temporal(incoming, middle, kernel, glu=True)
        self.spatial = GraphConv(middle, middle, supports)
        self.temporal_out = Temporal(middle, outgoing, kernel, glu=False)
        self.norm, self.dropout = NodeNorm(outgoing), nn.Dropout(dropout)

    def forward(self, x):
        return self.dropout(self.norm(self.temporal_out(self.spatial(self.temporal_in(x)))))


class STGCN(nn.Module):
    def __init__(
        self,
        adjacency,
        history=60,
        horizon=60,
        incoming=4,
        classes=4,
        temporal_kernel=3,
        graph_order=3,
        blocks=((16, 64), (16, 64)),
        dropout=0.1,
    ):
        super().__init__()
        supports = chebyshev_supports(adjacency, graph_order)
        self.horizon, self.classes = horizon, classes
        stages = []
        remaining = history
        for channels in blocks:
            stages.append(Block(incoming, channels, temporal_kernel, supports, dropout))
            incoming = channels[-1]
            remaining -= 2 * (temporal_kernel - 1)
        if remaining < 1:
            raise ValueError("HISTORY_TOO_SHORT_FOR_BLOCKS")
        self.blocks = nn.Sequential(*stages)
        self.collapse = Temporal(incoming, incoming, remaining, glu=True)
        self.norm = NodeNorm(incoming)
        self.hidden = nn.Conv2d(incoming, incoming, 1)
        self.head = nn.Conv2d(incoming, horizon * classes, 1)

    def forward(self, x):
        z = torch.sigmoid(self.hidden(self.norm(self.collapse(self.blocks(x)))))
        z = self.head(z).squeeze(2)  # [B,H*C,N], no mixing across nodes in the head
        return z.reshape(z.shape[0], self.horizon, self.classes, z.shape[-1]).permute(0, 1, 3, 2)
