import json
from pathlib import Path

import numpy as np
import pytest

from traffic_platform.preprocessing import CausalPreprocessor


def test_golden_offline_online_parity_and_restart():
    root = Path(__file__).parent / "fixtures"
    parameters = json.loads((root / "preprocessing.json").read_text())
    with np.load(root / "preprocessing.npz") as archive:
        data = dict(archive)
    processor = CausalPreprocessor(["a", "b"], data["mean"], data["std"], parameters)
    outputs = []
    for i, clock in enumerate(data["clock"]):
        x, quality = processor.step(int(clock), data["observed"][i])
        outputs.append(x)
        assert quality.shape == (2, 2)
        if i == 180:
            processor = CausalPreprocessor(["a", "b"], data["mean"], data["std"], parameters,
                                           processor.snapshot())
    np.testing.assert_allclose(outputs, data["expected"], atol=1e-6)
    with pytest.raises(ValueError, match="CONSECUTIVE"):
        processor.step(int(data["clock"][-1]) + 120, data["observed"][-1])
