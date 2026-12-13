import json
from pathlib import Path

from psycopg.types.json import Jsonb

from . import lake_catalog as catalog
from .lake_job import run_job
from .lake_retention import retire
from .lake_service import Lake
from .lake_checkpoint import backup, restore


def arguments(sub):
    sub.add_parser('lake-cycle')
    sub.add_parser('lake-status')
    sub.add_parser('lake-backup-catalog')
    p = sub.add_parser('lake-copy-legacy')
    p.add_argument('--source-bucket', required=True)
    p = sub.add_parser('lake-restore-catalog')
    p.add_argument('--sha256', required=True)
    p = sub.add_parser('lake-register-source')
    p.add_argument('--source-id', required=True)
    p.add_argument('--uri', required=True)
    p.add_argument('--kind', choices=['bucket', 'dataset', 'manifest'], required=True)
    p.add_argument('--metadata-json', default='{}')
    p = sub.add_parser('lake-import-manifest')
    p.add_argument('--uri', required=True)
    p.add_argument('--sha256', required=True)
    for name in ('lake-backfill-minutes', 'lake-verify-minutes', 'lake-read-minutes'):
        p = sub.add_parser(name)
        p.add_argument('--start', type=int)
        p.add_argument('--stop', type=int)
        p.add_argument('--camera', action='append')
        if name == 'lake-backfill-minutes':
            p.add_argument('--commit-id', required=True, help='Pinned legacy minute_features commit')
        if name == 'lake-read-minutes':
            p.add_argument('--output', required=True)
    for name in ('lake-files', 'lake-read', 'lake-restore', 'lake-compact'):
        p = sub.add_parser(name)
        p.add_argument('--dataset', required=True)
        p.add_argument('--commit-id', required=name == 'lake-restore')
        if name == 'lake-compact':
            p.add_argument('--date', help='UTC date YYYY-MM-DD; default is oldest partition with multiple files')
        if name in ('lake-files', 'lake-read'):
            p.add_argument('--start', type=int)
            p.add_argument('--stop', type=int)
        if name == 'lake-read':
            p.add_argument('--camera', action='append')
            p.add_argument('--output', required=True)
    p = sub.add_parser('lake-retention')
    p.add_argument('--apply', action='store_true')
    p.add_argument('--max-minutes', type=int, default=100)
    from .lake_query import DATASETS, DEFAULT_SCAN_BYTES
    p = sub.add_parser('lake-query', help='Run DuckDB SQL on a committed Silver or Gold snapshot')
    p.add_argument('--dataset', choices=DATASETS, required=True)
    sql = p.add_mutually_exclusive_group(required=True)
    sql.add_argument('--sql')
    sql.add_argument('--sql-file', type=Path)
    p.add_argument('--commit-id')
    p.add_argument('--start', type=int, help='Inclusive UTC Unix seconds')
    p.add_argument('--stop', type=int, help='Exclusive UTC Unix seconds')
    p.add_argument('--camera', action='append')
    p.add_argument('--max-scan-bytes', type=int, default=DEFAULT_SCAN_BYTES)
    p.add_argument('--max-rows', type=int, default=10000)
    p.add_argument('--output', type=Path, help='Write result JSON to this path instead of stdout')


def dispatch(args, store, settings):
    if args.command == 'lake-register-source':
        if not args.uri.startswith(('hf://buckets/', 'hf://datasets/')) or '?' in args.uri or '#' in args.uri:
            raise ValueError('SOURCE_REQUIRES_DURABLE_HF_URI_WITHOUT_CREDENTIALS')
        metadata = json.loads(args.metadata_json)
        if not isinstance(metadata, dict):
            raise ValueError('SOURCE_METADATA_MUST_BE_OBJECT')
        # Registry is descriptive; a bucket registration is not an immutable inventory snapshot.
        metadata.setdefault('inventory_complete', False)
        with store.connect() as conn:
            conn.execute('INSERT INTO lake_sources(source_id,uri,kind,metadata) VALUES(%s,%s,%s,%s) '
                         'ON CONFLICT(source_id) DO UPDATE SET uri=excluded.uri,kind=excluded.kind,'
                         'metadata=excluded.metadata', (args.source_id, args.uri, args.kind, Jsonb(metadata)))
        result = {'source_id': args.source_id, 'registered': True}
    elif args.command == 'lake-status':
        with store.connect() as conn:
            result = catalog.summary(conn, settings.lake_bucket_uri)
    elif args.command == 'lake-retention':
        result = retire(store, settings, args.apply, args.max_minutes)
    elif args.command == 'lake-cycle':
        return run_job(store, settings)
    else:
        lake = Lake(store, settings)
        if args.command == 'lake-backup-catalog':
            result = backup(lake)
        elif args.command == 'lake-copy-legacy':
            from .lake_migration import copy_legacy
            result = copy_legacy(lake, args.source_bucket)
        elif args.command == 'lake-restore-catalog':
            result = restore(lake, args.sha256)
        elif args.command == 'lake-import-manifest':
            result = lake.import_manifest(args.uri, args.sha256)
        elif args.command == 'lake-backfill-minutes':
            result = lake.backfill_minutes(args.commit_id, args.start, args.stop, args.camera)
        elif args.command == 'lake-verify-minutes':
            result = lake.verify_minutes(args.start, args.stop, args.camera)
        elif args.command == 'lake-read-minutes':
            rows = lake.read_minutes(start=args.start, stop=args.stop, cameras=args.camera)
            Path(args.output).write_text(json.dumps(catalog.json_safe(rows)))
            result = {'dataset': settings.lake_minute_dataset, 'rows': len(rows), 'output': args.output}
        elif args.command == 'lake-files':
            result = lake.select_files(args.dataset, args.commit_id, args.start, args.stop)
        elif args.command == 'lake-read':
            result = lake.read(args.dataset, args.commit_id, args.start, args.stop, args.camera)
            Path(args.output).write_text(json.dumps(catalog.json_safe(result)))
            result = {'rows': len(result), 'output': args.output}
        elif args.command == 'lake-query':
            from .lake_query import MAX_SQL_BYTES, query, write_result
            if args.sql_file:
                with args.sql_file.open('rb') as source:
                    sql_bytes = source.read(MAX_SQL_BYTES + 1)
                if len(sql_bytes) > MAX_SQL_BYTES:
                    raise ValueError('EMPTY_OR_OVERSIZED_LAKE_QUERY')
                sql = sql_bytes.decode('utf-8')
            else:
                sql = args.sql
            result = query(lake, args.dataset, sql, commit_id=args.commit_id, start=args.start, stop=args.stop,
                           cameras=args.camera, max_scan_bytes=args.max_scan_bytes, max_rows=args.max_rows)
            if args.output:
                write_result(args.output, result)
                result = {**result, 'rows': len(result['rows']), 'output': str(args.output)}
        elif args.command == 'lake-restore':
            result = lake.restore(args.dataset, args.commit_id)
        elif args.command == 'lake-compact':
            result = lake.compact(args.dataset, date=args.date)
        else:
            raise ValueError('UNKNOWN_LAKE_COMMAND')
    print(json.dumps(catalog.json_safe(result)))
    return result
