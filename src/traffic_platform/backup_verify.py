"""Read-only logical verification after restoring a backup to an isolated PostgreSQL database."""

import argparse
import json
import os
from datetime import timedelta
from pathlib import Path
from urllib.parse import urlsplit


def verify(directory, database_url):
    from fastapi.testclient import TestClient
    from psycopg import sql

    from .api import create_app
    from .settings import Settings
    from .store import Store

    if not urlsplit(database_url).path.endswith('_test'):
        raise ValueError('BACKUP_VERIFY_REQUIRES_ISOLATED_TEST_DATABASE')
    snapshot = json.loads((Path(directory) / 'snapshot.json').read_text())
    store = Store(database_url)
    with store.connect() as conn:
        actual = {name: conn.execute(sql.SQL('SELECT count(*) AS n FROM {}').format(sql.Identifier('public', name)))
                       .fetchone()['n'] for name in snapshot['table_counts']}
        if actual != snapshot['table_counts']:
            raise ValueError('RESTORED_TABLE_COUNTS_MISMATCH')
        schema = [r['version'] for r in conn.execute('SELECT version FROM platform_schema ORDER BY version')]
        if schema != snapshot['schema_versions']:
            raise ValueError('RESTORED_SCHEMA_VERSIONS_MISMATCH')
        heads = conn.execute("SELECT bucket_uri,lane,dataset,commit_id FROM lake_commits WHERE state='COMMITTED' "
                             "AND NOT EXISTS(SELECT 1 FROM lake_commits child WHERE child.parent_id=lake_commits.commit_id "
                             "AND child.state='COMMITTED') ORDER BY bucket_uri,lane,dataset").fetchall()
        if heads != snapshot['lake_heads']:
            raise ValueError('RESTORED_LAKE_HEADS_MISMATCH')
        image = conn.execute('SELECT inventory_id,camera_id,captured_at FROM lake_image_index LIMIT 1').fetchone()
        inventory = conn.execute('SELECT bucket_uri,lane FROM lake_image_inventories WHERE inventory_id=%s',
                                 (image['inventory_id'],)).fetchone() if image else None
    settings = Settings(database_url=database_url, api_token='restore-test',
                        lake_dir=str(Path(directory).resolve().parent / 'verification-cache'),
                        lake_bucket_uri=inventory['bucket_uri'] if inventory else 'file:///tmp/restore-query',
                        lane=inventory['lane'] if inventory else 'live')
    client = TestClient(create_app(settings, store), headers={'Authorization': 'Bearer restore-test'})
    assert client.get('/health/ready').status_code == 200
    if image:
        result = client.get('/lake/images', params={
            'inventory_id': image['inventory_id'], 'camera_id': image['camera_id'],
            'start': image['captured_at'].isoformat(),
            'stop': (image['captured_at'] + timedelta(seconds=1)).isoformat(), 'limit': 1})
        if result.status_code != 200 or not result.json():
            raise ValueError('RESTORED_IMAGE_API_QUERY_FAILED')
    return {'passed': True, 'tables_verified': len(actual), 'table_counts': actual,
            'schema_versions': schema, 'lake_heads_verified': len(heads),
            'api_ready': True, 'historical_image_api_verified': bool(image),
            'scope': 'restored PostgreSQL and API; encrypted archive extraction verifies all file checksums'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--directory', required=True)
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    result = verify(args.directory, os.environ['BACKUP_RESTORE_DATABASE_URL'])
    from .backup_bundle import save_json
    save_json(args.output, result)
    print(json.dumps({'passed': result['passed'], 'tables_verified': result['tables_verified'],
                      'lake_heads_verified': result['lake_heads_verified']}))


if __name__ == '__main__':
    main()
