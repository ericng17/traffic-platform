"""Read-only DuckDB SQL over one committed Silver or Gold snapshot."""

import json
import os
import shutil
import tempfile
from datetime import date, datetime, time
from decimal import Decimal
from pathlib import Path

import pyarrow as pa

from .lake_catalog import KEYS
from .lake_receipts import MINUTE_DATASETS
from .lake_service import MINUTE_REVISION_FIELDS, SCHEMAS_BY_DATASET
from .sources import sha256_file

DATASETS = ('counts', *MINUTE_DATASETS)
DEFAULT_SCAN_BYTES = 1024**3
MAX_RESULT_BYTES = 16 * 1024**2
MAX_SQL_BYTES = 64 * 1024


def _stage(lake, objects, directory):
    paths = []
    for index, obj in enumerate(objects):
        # Ordered filenames preserve the PyArrow reader's tie-break: object key, then row position.
        path = directory / f'{index:08d}.parquet'
        cached = lake.stage / (obj['sha256'] + '.parquet')
        try:
            os.link(cached, path)
        except OSError:
            pass  # Cold cache, concurrent eviction, or a different filesystem.
        if path.exists() and (path.stat().st_size != obj['bytes'] or sha256_file(path) != obj['sha256']):
            path.unlink()
        if not path.exists():
            lake.backend.verified_download(obj['object_key'], path, obj['sha256'])
            if path.stat().st_size != obj['bytes']:
                raise ValueError('LAKE_QUERY_FILE_SIZE_MISMATCH')
        paths.append(str(path))
    return paths


def _load(connection, dataset, paths, start, stop, cameras):
    schema = SCHEMAS_BY_DATASET[dataset]
    if not paths:
        connection.register('_empty', pa.Table.from_batches([], schema=schema))
        connection.execute(f'CREATE TEMP TABLE {dataset} AS SELECT * FROM _empty')
        connection.unregister('_empty')
        return

    time_column = 'captured_at' if dataset == 'counts' else 'minute_end'
    placeholder = 'to_timestamp(?)' if dataset == 'counts' else '?'
    predicates, params = [], [paths]
    for operator, value in (('>=', start), ('<', stop)):
        if value is not None:
            predicates.append(f'{time_column} {operator} {placeholder}')
            params.append(value)
    if cameras:
        predicates.append('camera_id IN (SELECT unnest(?::VARCHAR[]))')
        params.append(list(cameras))
    where = ' WHERE ' + ' AND '.join(predicates) if predicates else ''
    columns = ', '.join(schema.names)
    connection.sql(f'SELECT {columns}, filename, file_row_number '
                   'FROM read_parquet(?, filename=true, file_row_number=true, hive_partitioning=false)'
                   + where, params=params).create_view('_physical')
    keys = ', '.join(KEYS[dataset])
    if dataset in MINUTE_DATASETS:
        if dataset == 'minute_series_v1' and connection.execute(
                'SELECT 1 FROM _physical WHERE missing IS DISTINCT FROM (counts IS NULL) LIMIT 1').fetchone():
            raise ValueError('GOLD_MISSING_FLAG_MISMATCH')
        fields = ', '.join(f'{name} := {name}' for name in MINUTE_REVISION_FIELDS)
        if connection.execute(f'SELECT 1 FROM _physical GROUP BY {keys}, revision '
                              f'HAVING count(DISTINCT struct_pack({fields})) > 1 LIMIT 1').fetchone():
            raise ValueError('CONFLICTING_MINUTE_REVISION')
        order = 'revision DESC, filename, file_row_number'
    else:
        # Group only the narrow keys first. Most Silver snapshots have no duplicate event payloads.
        connection.execute(f'CREATE TEMP TABLE _duplicate_keys AS SELECT {keys} FROM _physical '
                           f'GROUP BY {keys} HAVING count(*) > 1')
        if not connection.execute('SELECT 1 FROM _duplicate_keys LIMIT 1').fetchone():
            connection.execute(f'CREATE TABLE {dataset} AS SELECT {columns} FROM _physical')
            connection.execute('DROP TABLE _duplicate_keys')
            connection.execute('DROP VIEW _physical')
            return
        fields = ', '.join(f'{name} := {name}' for name in schema.names if name not in KEYS[dataset])
        if connection.execute(f'SELECT 1 FROM _physical JOIN _duplicate_keys USING ({keys}) GROUP BY {keys} '
                              f'HAVING count(DISTINCT struct_pack({fields})) > 1 LIMIT 1').fetchone():
            raise ValueError('CONFLICTING_LOGICAL_LAKE_KEY')
        connection.execute('DROP TABLE _duplicate_keys')
        order = 'filename, file_row_number'
    connection.execute(f'CREATE TABLE {dataset} AS SELECT {columns} FROM _physical '
                       f'QUALIFY row_number() OVER (PARTITION BY {keys} ORDER BY {order}) = 1')
    connection.execute('DROP VIEW _physical')


def _json_value(value):
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)  # Keep DECIMAL precision in JSON.
    if isinstance(value, bytes):
        return value.hex()
    raise TypeError(f'Unsupported SQL result type for JSON: {type(value).__name__}')


def _result(connection, sql, limit):
    cursor = connection.execute(sql)
    columns = [item[0] for item in cursor.description]
    rows, size = [], 0
    while batch := cursor.fetchmany(128):
        for row in batch:
            if len(rows) == limit:
                raise ValueError('LAKE_QUERY_RESULT_ROW_CAP_EXCEEDED_USE_SQL_LIMIT_OR_AGGREGATE')
            encoded = json.dumps(row, default=_json_value, allow_nan=False)
            size += len(encoded.encode('utf-8'))
            if size > MAX_RESULT_BYTES:
                raise ValueError('LAKE_QUERY_RESULT_BYTE_CAP_EXCEEDED')
            rows.append(json.loads(encoded))
    return columns, rows


def query(lake, dataset, sql, *, commit_id=None, start=None, stop=None, cameras=None,
          max_scan_bytes=DEFAULT_SCAN_BYTES, max_rows=10000):
    if dataset not in DATASETS:
        raise ValueError('LAKE_QUERY_REQUIRES_SILVER_OR_GOLD_DATASET')
    if (start is not None and stop is not None and start >= stop
            or not 1 <= max_rows <= 100000 or not 1 <= max_scan_bytes <= 16 * 1024**3):
        raise ValueError('INVALID_LAKE_QUERY_BOUNDS')
    if not sql.strip() or len(sql.encode('utf-8')) > MAX_SQL_BYTES:
        raise ValueError('EMPTY_OR_OVERSIZED_LAKE_QUERY')
    try:
        import duckdb
    except ImportError:
        raise RuntimeError('DuckDB is required. Install the query extra with uv sync --locked --extra query.') from None

    with tempfile.TemporaryDirectory(prefix='query-', dir=lake.root) as scratch:
        directory = Path(scratch).resolve()
        with duckdb.connect(str(directory / 'snapshot.duckdb'), config={
            'threads': 2, 'memory_limit': '512MiB', 'temp_directory': str(directory / 'spill'),
            'max_temp_directory_size': '2GiB', 'preserve_insertion_order': False,
            'allow_persistent_secrets': False, 'autoload_known_extensions': False, 'autoinstall_known_extensions': False,
        }) as conn:
            conn.execute("SET TimeZone='UTC'")
            statements = conn.extract_statements(sql)
            if len(statements) != 1 or statements[0].type != duckdb.StatementType.SELECT:
                raise ValueError('LAKE_QUERY_REQUIRES_ONE_SELECT')
            resolved, objects = lake.select_snapshot(dataset, commit_id, start, stop)
            if resolved is None:
                raise ValueError('COMMITTED_LAKE_SNAPSHOT_NOT_FOUND_IN_SCOPE')
            scan_bytes = sum(obj['bytes'] for obj in objects)
            if scan_bytes > max_scan_bytes:
                raise ValueError('LAKE_QUERY_SCAN_BYTE_CAP_EXCEEDED_NARROW_TIME_RANGE')
            if scan_bytes > shutil.disk_usage(directory).free:
                raise ValueError('LAKE_QUERY_INSUFFICIENT_STAGING_DISK')
            _load(conn, dataset, _stage(lake, objects, directory), start, stop, cameras)
            conn.execute('SET enable_external_access=false')
            conn.execute('SET lock_configuration=true')
            columns, rows = _result(conn, sql, max_rows)
    return {'dataset': dataset, 'commit_id': resolved, 'bucket_uri': lake.backend.uri, 'lane': lake.settings.lane,
            'files': len(objects), 'scan_bytes': scan_bytes, 'columns': columns, 'rows': rows}


def write_result(path, result):
    path = Path(path)
    with tempfile.NamedTemporaryFile(mode='w', dir=path.parent, encoding='utf-8', delete=False) as stream:
        temporary = Path(stream.name)
        try:
            json.dump(result, stream, ensure_ascii=False, allow_nan=False)
            stream.write('\n')
            stream.close()
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)
