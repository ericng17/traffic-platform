from pathlib import Path
from dataclasses import replace

import pytest

from traffic_platform.contracts import CountEvent
from traffic_platform.lake_retention import retire
from traffic_platform.lake_service import Lake
from traffic_platform.lake_checkpoint import backup, restore
from traffic_platform.lake_job import run_job
from test_lake import add_counts, settings_for


@pytest.mark.integration
@pytest.mark.parametrize('dataset', ['counts', 'minute_features', 'minute_series_v1'])
def test_warm_cache_cannot_hide_remote_corruption_before_retirement(integration_store, tmp_path, dataset):
    store = integration_store
    add_counts(store, 1)
    settings = settings_for(store, tmp_path)
    lake = Lake(store, settings)
    lake.cycle()
    with store.connect() as conn:
        conn.execute("UPDATE count_events SET created_at=now()-interval '4 days'")
    assert lake.read(dataset)  # valid warm bytes must not authorize purging a corrupt remote snapshot.
    obj = lake.select_files(dataset)[0]
    (tmp_path / 'remote' / obj['object_key']).write_bytes(b'corrupt')
    with pytest.raises(ValueError, match='REMOTE_READBACK_REQUIRED'):
        retire(store, settings, apply=True)
    with store.connect() as conn:
        assert conn.execute('SELECT count(*) AS n FROM count_events').fetchone()['n'] == 2
        assert conn.execute('SELECT count(*) AS n FROM lake_sealed_minutes').fetchone()['n'] == 0
        assert conn.execute('SELECT count(*) AS n FROM image_count_records').fetchone()['n'] == 2


@pytest.mark.integration
def test_retired_rows_restore_from_cold_bytes_and_keep_durable_count_index(integration_store, tmp_path):
    store = integration_store
    events = add_counts(store, 1)
    settings = settings_for(store, tmp_path)
    lake = Lake(store, settings)
    lake.cycle()
    expected = lake.read('counts')
    with store.connect() as conn:
        conn.execute("UPDATE count_events SET created_at=now()-interval '4 days'")
    result = retire(store, settings, apply=True)
    assert result['raw_rows'] == 2 and result['remote_readback_files'] >= 6
    assert retire(store, settings, apply=True)['raw_rows'] == 0
    checkpoint = backup(lake)
    with store.connect() as conn:
        conn.execute('DELETE FROM lake_commit_objects; DELETE FROM lake_receipts; DELETE FROM lake_commits; DELETE FROM lake_objects')
    restore(lake, checkpoint['sha256'])
    for file in Path(lake.stage).glob('*.parquet'):
        file.unlink()
    assert lake.read('counts') == expected
    with store.connect() as conn:
        assert conn.execute('SELECT count(*) AS n FROM image_count_records').fetchone()['n'] == 2
        assert conn.execute('SELECT count(*) AS n FROM count_events').fetchone()['n'] == 0
        assert not store.insert_count(conn, 'live', CountEvent.model_validate(events[0]))
        assert conn.execute("SELECT count(*) AS n FROM dead_letters WHERE stage='RETIRED_MINUTE'").fetchone()['n'] == 1


@pytest.mark.integration
def test_automatic_retirement_budget_covers_arrival_during_a_worst_case_28_camera_cycle(integration_store, tmp_path):
    store = integration_store
    add_counts(store, 1)
    with store.connect() as conn:
        conn.execute("UPDATE count_events SET created_at=now()-interval '4 days'")
    result = run_job(store, replace(settings_for(store, tmp_path), lake_retention_apply=1))
    assert result['retention']['max_minutes'] >= 28 * (12 + 15)
    assert result['retention']['raw_rows'] == 2
    assert result['retention']['remote_readback_files'] >= 6
