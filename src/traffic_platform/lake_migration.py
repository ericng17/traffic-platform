"""Copy pinned legacy Silver snapshots to a new destination without changing their bytes."""

from dataclasses import replace

from . import lake_catalog as catalog
from .image_inventory import require
from .lake_service import Lake


def copy_legacy(lake, source_bucket):
    require(source_bucket != lake.backend.uri, 'MIGRATION_REQUIRES_DIFFERENT_DESTINATIONS')
    source = Lake(lake.store, replace(lake.settings, lake_bucket_uri=source_bucket))
    pinned = {}
    with lake.store.connect() as conn:
        for dataset in ('counts', 'minute_features'):
            head = catalog.latest(conn, source_bucket, dataset, lake.settings.lane)
            if head:
                pinned[dataset] = (head['commit_id'], catalog.files(conn, head['commit_id']))
    results = {}
    with lake.store.connect() as conn:
        conn.execute('SELECT pg_advisory_lock(hashtext(%s))', ('lake:' + lake.backend.uri + ':' + lake.settings.lane,))
        # Restage from pinned source before retrying any interrupted publication.
        prepared = {}
        for dataset, (head, objects) in pinned.items():
            prepared[dataset] = [lake._object(dataset, source._local(obj), obj['rows'],
                                             [obj['metadata']['time_min'], obj['metadata']['time_max']],
                                             {'migrated_from': {'bucket_uri': source_bucket, 'commit_id': head,
                                                                'object_id': obj['object_id'], 'sha256': obj['sha256']}})
                                 for obj in objects]
        pending = conn.execute("SELECT manifest,receipts FROM lake_commits WHERE bucket_uri=%s AND lane=%s AND state='PENDING'",
                               (lake.backend.uri, lake.settings.lane)).fetchall()
        for row in pending:
            require(not row['receipts'] and all(o['metadata'].get('migrated_from', {}).get('bucket_uri') == source_bucket
                                               for o in row['manifest']['add']), 'MIGRATION_FOREIGN_PENDING')
            lake._finish(conn, row['manifest'], [])
        for dataset, objects in prepared.items():
            commit = lake._publish(conn, dataset, [], objects)
            require({o['object_id'] for o in objects} <= {o['object_id'] for o in catalog.files(conn, commit)}, 'MIGRATION_MEMBERSHIP')
            results[dataset] = {'source_commit_id': pinned[dataset][0], 'target_commit_id': commit,
                                'physical_rows_copied': sum(o['rows'] for o in objects), 'objects': len(objects)}
    return {'source_bucket': source_bucket, 'target_bucket': lake.backend.uri, 'lane': lake.settings.lane, 'datasets': results}
