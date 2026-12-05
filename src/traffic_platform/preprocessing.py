"""Causal online equivalent of the thesis seasonal/Kalman input repair.

Parameters are fit offline only. Observed means remain inputs even when target quality is low.
The minute-end convention, UTC+7 profile midpoint, 30-minute gap, and class order are preserved.
"""

import numpy as np


class CausalPreprocessor:
    def __init__(self, node_ids, mean, std, parameters, state=None):
        self.nodes = list(node_ids)
        self.mean, self.std = np.asarray(mean), np.asarray(std)
        self.rho, self.q, self.r = [np.asarray([parameters[n][k] for n in node_ids], np.float64)
                                   for k in ("rho", "q", "r")]
        self.bins = np.stack([parameters[n]["profile_bins"] for n in node_ids], axis=2)
        self.variance = np.asarray([parameters[n]["initial_variance"] for n in node_ids], np.float64)
        if self.mean.shape != (len(node_ids), 4) or self.std.shape != self.mean.shape:
            raise ValueError("SCALER_NODE_OR_CLASS_SHAPE_MISMATCH")
        if self.bins.shape != (2, 96, len(node_ids), 4):
            raise ValueError("EXPECTED_15_MINUTE_SEASONAL_BINS")
        arrays = (self.mean, self.std, self.rho, self.q, self.r, self.bins, self.variance)
        if not all(np.isfinite(a).all() for a in arrays) or np.any(self.std <= 0):
            raise ValueError("INVALID_PREPROCESSING_PARAMETERS")
        self.state = np.zeros_like(self.mean, dtype=np.float64)
        self.p = self.variance.copy()
        self.age = np.full(len(node_ids), 10**6, np.int64)
        self.clock = None
        if state is not None:
            self.restore(state)

    def profile(self, clock):
        local = int(clock) + 7 * 3600 - 30
        day = int(((local // 86400 + 3) % 7) >= 5)
        coordinate = (local % 86400) / 900 - 0.5
        lo = int(np.floor(coordinate))
        fraction = coordinate - lo
        return (1 - fraction) * self.bins[day, lo % 96] + fraction * self.bins[day, (lo + 1) % 96]

    def step(self, clock, observed):
        if clock % 60 or (self.clock is not None and clock != self.clock + 60):
            raise ValueError("PREPROCESSOR_REQUIRES_CONSECUTIVE_MINUTE_ENDS")
        observed = np.asarray(observed, np.float64)
        if observed.shape != self.mean.shape:
            raise ValueError("OBSERVATION_NODE_ORDER_OR_SHAPE_MISMATCH")
        available = np.isfinite(observed).all(axis=1)
        if np.any(np.isfinite(observed).any(axis=1) != available):
            raise ValueError("PARTIAL_CLASS_OBSERVATION")
        profile = self.profile(clock)
        self.state *= self.rho
        self.p = self.rho * self.rho * self.p + self.q
        gain = self.p / (self.p + self.r)
        self.state[available] += gain[available] * (
            observed[available] - profile[available] - self.state[available]
        )
        self.p[available] *= 1 - gain[available]
        self.age += 1
        self.age[available] = 0
        repaired = np.maximum(0, profile + self.state)
        repaired[self.age > 30] = np.maximum(0, profile[self.age > 30])
        repaired[available] = observed[available]
        self.clock = int(clock)
        normalized = ((repaired - self.mean) / self.std).astype(np.float32)
        quality = np.stack([available.astype(float), np.log1p(np.minimum(self.age, 1440)) / np.log(1441)], axis=-1)
        return normalized, quality.astype(np.float32)

    def snapshot(self):
        return {"state": self.state.tolist(), "p": self.p.tolist(), "age": self.age.tolist(),
                "clock": self.clock}

    def restore(self, state):
        self.state, self.p = np.asarray(state["state"], float), np.asarray(state["p"], float)
        self.age, self.clock = np.asarray(state["age"], np.int64), int(state["clock"])
        if self.state.shape != self.mean.shape or self.p.shape != self.mean.shape:
            raise ValueError("PREPROCESSOR_STATE_SHAPE_MISMATCH")
        if self.age.shape != (len(self.nodes),) or self.clock % 60:
            raise ValueError("PREPROCESSOR_STATE_NODE_MISMATCH")
