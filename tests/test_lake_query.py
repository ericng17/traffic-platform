import json
from datetime import datetime, timezone

import pytest

from traffic_platform import cli
from traffic_platform.lake_catalog import json_safe
from traffic_platform.lake_query import query
from traffic_platform.lake_service import Lake
from traffic_platform.settings import Settings

from test_lake import add_counts, settings_for

duckdb = pytest.importorskip('duckdb')
TICK = 1800000000


@pytest.mark.integration
def test_query_pins_snapshot_and_matches_pyarrow_after_correction_and_compaction(integration_store, tmp_path):
    lake = Lake(integration_store, settings_for(integration_store, tmp_path))
    sql = 'SELECT * FROM minute_series_v1 ORDER BY camera_id, detector_id, minute_end'
    add_counts(integration_store, 2)
    lake.cycle()
    first = query(lake, 'minute_series_v1', sql)
    add_counts(integration_store, 2, revision=3)
    lake.cycle()
    latest = query(lake, 'minute_series_v1', sql)
    assert first['commit_id'] != latest['commit_id']
    assert query(lake, 'minute_series_v1', sql, commit_id=first['commit_id']) == first
    rows = [dict(zip(latest['columns'], row, strict=True)) for row in latest['rows']]
    assert rows == json_safe(sorted(lake.read('minute_series_v1'), key=lambda row: row['camera_id']))
    assert [row['revision'] for row in rows] == [3, 3]
    day = datetime.fromtimestamp(TICK, timezone.utc).date().isoformat()
    lake.compact('minute_series_v1', date=day)
    compacted = query(lake, 'minute_series_v1', sql)
    assert compacted['rows'] == latest['rows'] and compacted['files'] < latest['files']
    assert query(lake, 'minute_series_v1', sql, commit_id=first['commit_id']) == first


@pytest.mark.integration
def test_query_cli_silver_filters_and_output_without_migration(integration_store, tmp_path, monkeypatch, capsys):
    settings = settings_for(integration_store, tmp_path)
    lake = Lake(integration_store, settings)
    add_counts(integration_store, 2)
    lake.cycle()
    output = tmp_path / 'query.json'
    sql = tmp_path / 'query.sql'
    sql.write_text('WITH c AS (SELECT * FROM counts) SELECT count(*) AS images, sum(counts[1]) AS bikes FROM c;')
    monkeypatch.setenv('DATABASE_URL', settings.database_url)
    monkeypatch.setenv('LAKE_DIR', settings.lake_dir)
    monkeypatch.setenv('LAKE_BUCKET_URI', settings.lake_bucket_uri)
    monkeypatch.setenv('LANE', 'live')
    monkeypatch.setattr(cli.Store, 'migrate', lambda _: pytest.fail('lake-query must not migrate'))
    monkeypatch.setattr('sys.argv', ['traffic-platform', 'lake-query', '--dataset', 'counts', '--camera',
                                    'camera-1', '--start', str(TICK), '--stop', str(TICK + 20),
                                    '--sql-file', str(sql), '--output', str(output)])
    cli.main()
    result = json.loads(output.read_text())
    assert result['columns'] == ['images', 'bikes'] and result['rows'] == [[1, 1.0]]
    assert json.loads(capsys.readouterr().out)['commit_id'] == result['commit_id']
    with pytest.raises(ValueError, match='SNAPSHOT_NOT_FOUND'):
        query(lake, 'minute_series_v1', 'SELECT count(*) FROM minute_series_v1', commit_id=result['commit_id'])
    assert query(lake, 'counts', 'SELECT count(*) FROM counts', start=TICK + 100)['rows'] == [[0]]


def fixture_lake(tmp_path, dataset, rows):
    lake = Lake(None, Settings(lake_dir=str(tmp_path / 'cache'), lake_bucket_uri='file://' + str(tmp_path / 'remote')))
    objects = lake._parquet(dataset, rows)
    for obj in objects:
        path = lake.stage / (obj['sha256'] + '.parquet')
        lake.backend.put_verified(obj['key'], path, obj['sha256'])
        obj['object_key'] = obj['key']
    lake.select_snapshot = lambda *args: ('pinned-commit', objects)
    return lake, objects


def minute(**updates):
    return {'lane': 'live', 'camera_id': 'camera', 'detector_id': 'detector', 'minute_end': TICK,
            'revision': 2, 'counts': [1., 0., 2., 0.], 'valid_images': 2, 'error_images': 0,
            'span_seconds': 13., 'eligible': True, 'updated_at': datetime.fromtimestamp(TICK, timezone.utc),
            **updates}


def test_conflicting_old_revision_is_rejected_even_when_latest_is_valid(tmp_path):
    dataset = 'minute_series_v1'
    lake, _ = fixture_lake(tmp_path, dataset, [minute(), minute(counts=[2., 0., 2., 0.]), minute(revision=3)])
    with pytest.raises(ValueError, match='CONFLICTING_MINUTE_REVISION'):
        query(lake, dataset, f'SELECT count(*) FROM {dataset}')


@pytest.mark.parametrize('changed', [False, True])
def test_duplicate_silver_event_is_checked_before_deduplication(tmp_path, changed):
    source = {'lane': 'live', 'image_id': 'image', 'event_id': 'id', 'camera_id': 'camera',
              'detector_id': 'detector', 'captured_at': datetime.fromtimestamp(TICK, timezone.utc),
              'minute_end': TICK + 60, 'status': 'ok', 'counts': [1., 0., 2., 0.],
              'payload': '{}', 'created_at': datetime.fromtimestamp(TICK, timezone.utc)}
    other = {**source, 'payload': '{"changed":true}'} if changed else source
    lake, _ = fixture_lake(tmp_path, 'counts', [source, other])
    if changed:
        with pytest.raises(ValueError, match='CONFLICTING_LOGICAL_LAKE_KEY'):
            query(lake, 'counts', 'SELECT count(*) FROM counts')
    else:
        assert query(lake, 'counts', 'SELECT count(*) FROM counts')['rows'] == [[1]]


def test_query_uses_verified_files_and_blocks_non_select_or_external_reads(tmp_path):
    dataset = 'minute_series_v1'
    lake, objects = fixture_lake(tmp_path, dataset, [minute()])
    with pytest.raises(ValueError, match='ONE_SELECT'):
        query(lake, dataset, 'SELECT 1; SELECT 2')
    with pytest.raises(duckdb.PermissionException):
        query(lake, dataset, "SELECT * FROM read_text('pyproject.toml')")
    with pytest.raises(ValueError, match='SCAN_BYTE_CAP'):
        query(lake, dataset, f'SELECT * FROM {dataset}', max_scan_bytes=1)
    with pytest.raises(ValueError, match='RESULT_ROW_CAP'):
        query(lake, dataset, 'SELECT * FROM range(2)', max_rows=1)
    obj = objects[0]
    (lake.stage / (obj['sha256'] + '.parquet')).write_bytes(b'corrupt cached file')
    assert query(lake, dataset, f'SELECT count(*) FROM {dataset}')['rows'] == [[1]]
    (lake.backend.root / obj['object_key']).write_bytes(b'corrupt remote file')
    with pytest.raises(ValueError, match='REMOTE_LAKE_CHECKSUM_MISMATCH'):
        query(lake, dataset, f'SELECT count(*) FROM {dataset}')
