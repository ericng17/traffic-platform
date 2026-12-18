"""Query real HF snapshot bytes from an exported COMMITTED catalog; cold cache, anonymous reads."""
import argparse
import json
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace


def verify(catalog, datasets):
    with tempfile.TemporaryDirectory(prefix='traffic-hf-query-') as directory:
        root = Path(directory)
        os.environ['HF_HOME'] = str(root / 'hf')
        os.environ['HF_XET_CACHE'] = str(root / 'xet')
        os.environ['HF_XET_CHUNK_CACHE_SIZE_BYTES'] = '0'
        os.environ['HF_XET_SHARD_CACHE_SIZE_LIMIT'] = '67108864'
        from huggingface_hub import HfApi
        from traffic_platform.lake_storage import ObjectStore
        from traffic_platform.lake_query import query
        results = []
        for dataset in datasets:
            selected = catalog[dataset]
            if (selected['lane'] != 'backfill' or not selected['commit_id'] or not selected['files']
                    or selected['bucket_uri'] != 'hf://buckets/ericng17/traffic-lake-28-public'):
                raise ValueError('QUERY_PROOF_REQUIRES_FROZEN_28_CAMERA_CATALOG')
            class Snapshot:
                settings = SimpleNamespace(lane=selected['lane'])
                backend = ObjectStore(selected['bucket_uri'], api=HfApi(token=False))
                stage = root / ('empty-cache-' + dataset)
                def select_snapshot(self, name, commit_id=None, start=None, stop=None):
                    if name != dataset or (commit_id is not None and commit_id != selected['commit_id']):
                        raise ValueError('PINNED_QUERY_SCOPE_MISMATCH')
                    return selected['commit_id'], selected['files']
            lake = Snapshot()
            lake.root = root
            lake.stage.mkdir()
            sql = ('SELECT count(*),count(DISTINCT camera_id),count(*) FILTER(WHERE '
                   + ("status='error'" if dataset == 'counts' else 'eligible') + f') FROM {dataset}')
            result = query(lake, dataset, sql)
            expected = [2544857, 28, 1] if dataset == 'counts' else [729716, 28, 695359]
            if result['rows'] != [expected]:
                raise ValueError('HF_QUERY_HISTORICAL_ORACLE_MISMATCH')
            results.append(result)
        return {'passed': True, 'cache': 'fresh', 'anonymous_hf_read': True,
                'catalog_source': 'COMMITTED snapshot heads/file lists exported read-only from VPS PostgreSQL',
                'scope': '28-camera frozen history; DuckDB query, not live inference', 'results': results}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--catalog', type=Path, required=True)
    parser.add_argument('--dataset', choices=['counts', 'minute_series_v1', 'both'], default='both')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    report = verify(json.loads(args.catalog.read_text()), ['counts', 'minute_series_v1'] if args.dataset == 'both'
                    else [args.dataset])
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2))
    print(json.dumps({'passed': True, 'datasets': [row['dataset'] for row in report['results']]}))
