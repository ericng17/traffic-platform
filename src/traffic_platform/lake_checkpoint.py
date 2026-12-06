"""Remote recovery entry point for dataset heads and descriptive source registrations."""

import json

from psycopg.types.json import Jsonb

from . import lake_catalog as catalog
from .contracts import canonical, digest


def backup(lake):
    with lake.store.connect() as conn:
        sources = conn.execute('SELECT source_id,uri,kind,metadata FROM lake_sources ORDER BY source_id').fetchall()
        datasets = conn.execute("SELECT DISTINCT dataset FROM lake_commits WHERE bucket_uri=%s AND lane=%s "
                                "AND state='COMMITTED' ORDER BY dataset",
                                (lake.backend.uri, lake.settings.lane)).fetchall()
        heads = {r['dataset']: catalog.latest(conn, lake.backend.uri, r['dataset'],
                                             lake.settings.lane)['commit_id'] for r in datasets}
    value = {'format_version': 1, 'bucket_uri': lake.backend.uri, 'lane': lake.settings.lane,
             'sources': sources, 'heads': heads}
    checksum = digest(value)
    key = f'catalog/{lake.settings.lane}/{checksum}.json'
    path = lake.stage / (checksum + '.json')
    path.write_text(canonical(value))
    lake.backend.put_verified(key, path, checksum)
    # A small local recovery hint; the immutable remote JSON contains no cache paths or credentials.
    (lake.root / 'latest-catalog.json').write_text(canonical({'key': key, 'sha256': checksum}))
    return {'key': key, 'sha256': checksum, 'datasets': len(heads)}


def restore(lake, checksum):
    if len(checksum) != 64 or any(c not in '0123456789abcdef' for c in checksum):
        raise ValueError('INVALID_CHECKPOINT_SHA256')
    path = lake.stage / (checksum + '.json')
    lake.backend.verified_download(f'catalog/{lake.settings.lane}/{checksum}.json', path, checksum)
    value = json.loads(path.read_text())
    if value['format_version'] != 1 or value['bucket_uri'] != lake.backend.uri or value['lane'] != lake.settings.lane:
        raise ValueError('CHECKPOINT_SCOPE_MISMATCH')
    results = {dataset: lake.restore(dataset, head) for dataset, head in value['heads'].items()}
    with lake.store.connect() as conn:
        for source in value['sources']:
            conn.execute('INSERT INTO lake_sources(source_id,uri,kind,metadata) VALUES(%s,%s,%s,%s) '
                         'ON CONFLICT(source_id) DO NOTHING',
                         (source['source_id'], source['uri'], source['kind'], Jsonb(source['metadata'])))
    return {'datasets': results, 'sources': len(value['sources'])}
