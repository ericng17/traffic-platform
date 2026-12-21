import numpy as np
import pytest

from traffic_platform.forecast_benchmark import distribution, owned_database_url


def test_latency_distribution_retains_deadline_misses_and_empty_samples():
    result = distribution([-2, 1, 3, 10])
    assert result['n'] == 4
    assert result['p50'] == 2
    assert result['max'] == 10
    assert distribution([])['p99'] is None
    with pytest.raises(ValueError, match='NONFINITE'):
        distribution([np.inf])


def test_database_name_guard_cannot_point_to_production_or_escape_identifier():
    source = 'postgresql://user:encoded%40secret@localhost:5432/traffic_platform?sslmode=require'
    name = 'forecast_bench_' + 'a' * 24 + '_test'
    result = owned_database_url(source, name)
    assert result.endswith('/' + name + '?sslmode=require')
    assert 'encoded%40secret@localhost:5432' in result
    for bad in ['traffic_platform', 'postgres', 'other_test', name + '; DROP DATABASE postgres', '../' + name]:
        with pytest.raises(ValueError, match='OWNERSHIP_GUARD'):
            owned_database_url(source, bad)
    with pytest.raises(ValueError, match='SOURCE_DATABASE_GUARD'):
        owned_database_url(result, name)
