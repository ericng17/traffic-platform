"""Diffusion GRU encoder/decoder for the existing camera-count forecasting tensors.

References: Li et al., ICLR 2018, https://arxiv.org/abs/1707.01926;
https://github.com/liyaguang/DCRNN. This is an independent PyTorch adaptation.
"""

import math

import numpy as np
import torch
from torch import nn


def diffusion_basis(adjacency, order=2):
    """I plus independent Chebyshev recurrences for forward/reverse random walks.

    A[i,j] denotes an edge i->j. Transposed transition supports act on node-feature
    columns, following the author's TensorFlow implementation. No invented
    direction is added to a symmetric input graph; its two supports coincide.
    """
    graph = np.asarray(adjacency, dtype=np.float64)
    if graph.ndim != 2 or graph.shape[0] != graph.shape[1] or not len(graph):
        raise ValueError("ADJACENCY_MUST_BE_NONEMPTY_SQUARE")
    if not np.isfinite(graph).all() or (graph < 0).any() or order < 0:
        raise ValueError("INVALID_DIFFUSION_GRAPH_OR_ORDER")
    identity = np.eye(len(graph))
    result = [identity]
    for directed in (graph, graph.T):
        degree = directed.sum(axis=1, keepdims=True)
        transition = np.divide(directed, degree, out=np.zeros_like(directed), where=degree > 0).T
        previous, current = identity, transition
        for hop in range(1, order + 1):
            result.append(current)
            previous, current = current, 2 * transition @ current - previous
    return np.stack(result).astype(np.float32)


def sampling_probability(global_step, decay_steps):
    if global_step < 0 or decay_steps <= 0:
        raise ValueError("INVALID_CURRICULUM_STEP")
    value = global_step / decay_steps - math.log(decay_steps)
    return 0.0 if value > 60 else 1.0 / (1.0 + math.exp(value))


def diffuse(features, basis):
    # B,N,C -> B,N,K*C. Small dense supports avoid a sparse extension dependency.
    expanded = torch.einsum("knm,bmc->bnkc", basis, features)
    return expanded.flatten(start_dim=2)


class DCGRUCell(nn.Module):
    def __init__(self, incoming, hidden, matrices):
        super().__init__()
        self.hidden = hidden
        self.gates = nn.Linear((incoming + hidden) * matrices, 2 * hidden)
        self.candidate = nn.Linear((incoming + hidden) * matrices, hidden)
        for layer in (self.gates, self.candidate):
            nn.init.xavier_uniform_(layer.weight)
        nn.init.ones_(self.gates.bias)
        nn.init.zeros_(self.candidate.bias)

    def forward(self, features, state, basis):
        reset, update = torch.sigmoid(self.gates(diffuse(torch.cat((features, state), dim=-1), basis))).chunk(
            2, dim=-1
        )
        proposal = torch.tanh(self.candidate(diffuse(torch.cat((features, reset * state), dim=-1), basis)))
        return update * state + (1 - update) * proposal


class DCRNN(nn.Module):
    def __init__(
        self, adjacency, history=60, horizon=60, incoming=4, classes=4, hidden=64, layers=2, diffusion_order=2
    ):
        super().__init__()
        if min(history, horizon, incoming, classes, hidden, layers) < 1:
            raise ValueError("INVALID_MODEL_DIMENSIONS")
        basis = torch.from_numpy(diffusion_basis(adjacency, diffusion_order))
        self.register_buffer("diffusion_matrices", basis)
        self.nodes = len(adjacency)
        self.history, self.horizon = history, horizon
        self.incoming, self.classes, self.hidden = incoming, classes, hidden
        self.encoder = nn.ModuleList(
            [DCGRUCell(incoming if i == 0 else hidden, hidden, len(basis)) for i in range(layers)]
        )
        self.decoder = nn.ModuleList(
            [DCGRUCell(classes if i == 0 else hidden, hidden, len(basis)) for i in range(layers)]
        )
        self.projection = nn.Linear(hidden, classes)
        nn.init.xavier_uniform_(self.projection.weight)
        nn.init.zeros_(self.projection.bias)

    def forward(self, x, targets=None, target_mask=None, teacher_forcing=0.0):
        if x.ndim != 4 or tuple(x.shape[1:]) != (self.incoming, self.history, self.nodes):
            raise ValueError("EXPECTED_INPUT_B_C_HISTORY_N")
        if not 0 <= teacher_forcing <= 1:
            raise ValueError("INVALID_TEACHER_FORCING_PROBABILITY")
        if not self.training and (targets is not None or teacher_forcing):
            raise ValueError("EVALUATION_MUST_BE_AUTOREGRESSIVE_WITHOUT_LABELS")
        if targets is not None:
            shape = (x.shape[0], self.horizon, self.nodes, self.classes)
            if tuple(targets.shape) != shape or target_mask is None or tuple(target_mask.shape) != shape:
                raise ValueError("TEACHER_FORCING_REQUIRES_MATCHING_LABEL_MASK")
        if teacher_forcing and targets is None:
            raise ValueError("TEACHER_FORCING_REQUIRES_LABELS")
        state = [x.new_zeros(x.shape[0], self.nodes, self.hidden) for _ in self.encoder]
        for tick in x.permute(2, 0, 3, 1):
            features = tick
            for i, cell in enumerate(self.encoder):
                state[i] = cell(features, state[i], self.diffusion_matrices)
                features = state[i]
        decoder_input = x.new_zeros(x.shape[0], self.nodes, self.classes)
        outputs = []
        for minute in range(self.horizon):
            features = decoder_input
            for i, cell in enumerate(self.decoder):
                state[i] = cell(features, state[i], self.diffusion_matrices)
                features = state[i]
            prediction = self.projection(features)
            outputs.append(prediction)
            decoder_input = prediction
            if self.training and targets is not None and teacher_forcing > 0 and minute + 1 < self.horizon:
                valid = target_mask[:, minute].bool() & torch.isfinite(targets[:, minute])
                safe_label = torch.where(valid, targets[:, minute], torch.zeros_like(prediction))
                # One scalar Bernoulli per decoder step, as in the original scheduled sampling.
                selected = torch.rand((), device=x.device) < teacher_forcing
                decoder_input = torch.where(selected & valid, safe_label, prediction)
        return torch.stack(outputs, dim=1)
