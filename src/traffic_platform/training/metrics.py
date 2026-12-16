"""Metrics on original observed targets; real zeros remain in MAE/RMSE/WAPE."""

import numpy as np


class Metrics:
    def __init__(self, horizons=(15, 30, 60), classes=4):
        self.horizons = tuple(horizons)
        self.stats = {h: np.zeros((classes + 1, 7), dtype=np.float64) for h in self.horizons}

    def update(self, prediction, truth, mask):
        for h in self.horizons:
            p, y, m = prediction[:, h - 1], truth[:, h - 1], mask[:, h - 1]
            for c in range(y.shape[-1] + 1):
                if c == y.shape[-1]:
                    good, actual, estimate = m.all(axis=-1), y.sum(axis=-1), p.sum(axis=-1)
                else:
                    good, actual, estimate = m[..., c], y[..., c], p[..., c]
                actual, estimate = actual[good], estimate[good]
                error = estimate - actual
                nonzero = actual > 0
                self.stats[h][c] += [
                    len(actual),
                    np.abs(error).sum(),
                    (error**2).sum(),
                    np.abs(actual).sum(),
                    np.sum(np.abs(error[nonzero]) / actual[nonzero]),
                    nonzero.sum(),
                    np.sum(actual == 0),
                ]

    def result(self, names):
        result = {}
        for h, data in self.stats.items():
            rows = {}
            for name, (count, ae, se, total, ape, positive, zero) in zip([*names, "total_vehicles"], data):
                rows[name] = {
                    "n": int(count),
                    "mae": float(ae / count) if count else None,
                    "rmse": float(np.sqrt(se / count)) if count else None,
                    "wape_percent": float(100 * ae / total) if total else None,
                    "mape_nonzero_percent": float(100 * ape / positive) if positive else None,
                    "mape_n": int(positive),
                    "real_zero_targets": int(zero),
                }
            result[str(h)] = rows
        return result
