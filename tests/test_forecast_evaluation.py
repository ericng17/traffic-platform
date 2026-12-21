from datetime import datetime, timezone
import json
from pathlib import Path

import numpy as np
import pytest

from traffic_platform.forecast_evaluation import Scoreboard, frozen_profiles
from traffic_platform.preprocessing import CausalPreprocessor
from traffic_platform.training.data import window_origins


def test_observed_zeros_and_masked_missing_labels_have_different_denominators():
    score = Scoreboard(['camera'], horizon=1)
    truth = np.array([[[[0., 2., 3., 0.]]], [[[np.nan] * 4]]])
    prediction = np.array([[[[1., 1., 3., 0.]]], [[[1000.] * 4]]])
    mask = np.array([[[[True] * 4]], [[[False] * 4]]])
    score.update(prediction, truth, mask)
    result = score.result()['horizons_minutes']['1']
    assert result['2-wheel vehicles']['n'] == 1
    assert result['2-wheel vehicles']['real_zero_targets'] == 1
    assert result['2-wheel vehicles']['mae'] == 1
    assert result['2-wheel vehicles']['mape_nonzero_percent'] is None
    assert result['total_vehicles']['mae'] == 0  # Errors in two classes cancel in the sum.
    assert result['total_vehicles']['n'] == 1


@pytest.mark.parametrize('invalid', ['negative_prediction', 'nan_prediction', 'nan_label', 'int_mask'])
def test_invalid_predictions_and_unmasked_bad_truth_fail(invalid):
    p, y, mask = np.zeros((1, 1, 1, 4)), np.zeros((1, 1, 1, 4)), np.ones((1, 1, 1, 4), bool)
    if invalid == 'negative_prediction':
        p.flat[0] = -1
    elif invalid == 'nan_prediction':
        p.flat[0] = np.nan
    elif invalid == 'nan_label':
        y.flat[0] = np.nan
    else:
        mask = mask.astype(int)
    with pytest.raises(ValueError, match='EVALUATION_'):
        Scoreboard(['camera'], horizon=1).update(p, y, mask)


def test_vectorized_seasonal_baseline_matches_online_clock_at_day_boundaries():
    fixtures = Path(__file__).parent / 'fixtures'
    parameters = json.loads((fixtures / 'preprocessing.json').read_text())
    with np.load(fixtures / 'preprocessing.npz') as data:
        processor = CausalPreprocessor(['a', 'b'], data['mean'], data['std'], parameters)
    # Friday/Saturday local midnight, Sunday/Monday, and UTC date transitions.
    dates = ['2026-12-18T16:59:00', '2026-12-18T17:00:00', '2026-12-18T17:01:00',
             '2026-12-20T16:59:00', '2026-12-20T17:00:00', '2026-12-20T17:01:00']
    clocks = np.array([int(datetime.fromisoformat(d).replace(tzinfo=timezone.utc).timestamp())
                       for d in dates]).reshape(2, 3)
    expected = np.array([np.maximum(0, processor.profile(c)) for c in clocks.flat]).reshape(2, 3, 2, 4)
    np.testing.assert_allclose(frozen_profiles(parameters, ['a', 'b'], clocks), expected)


def test_chronological_test_targets_never_cross_split_or_score_fully_missing_windows():
    mask = np.zeros((200, 2), bool)
    mask[150, 1] = True
    origins = window_origins(mask, (100, 200), history=60, horizon=60)
    assert origins[0] == 99
    assert origins[-1] == 139
    assert (origins + 1 >= 100).all()
    assert (origins + 60 < 200).all()
    for origin in origins:
        assert mask[origin + 1:origin + 61].any()
    assert not len(window_origins(np.zeros_like(mask), (100, 200), 60, 60))
