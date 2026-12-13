"""Hold a write fence while pg_dump and cold operational files are captured (Docker helper)."""

import json
import select
import sys

from psycopg import sql

from .settings import Settings
from .store import Store


def main():
    store = Store(Settings.env().database_url)
    with store.connect() as conn:
        conn.execute("SET lock_timeout='30s'")
        conn.execute("SET statement_timeout='120s'")
        tables = [r['tablename'] for r in conn.execute("SELECT tablename FROM pg_tables WHERE schemaname='public' ORDER BY tablename")]
        conn.execute(sql.SQL('LOCK TABLE {} IN SHARE MODE').format(sql.SQL(',').join(
            sql.Identifier('public', name) for name in tables)))
        counts = {name: conn.execute(sql.SQL('SELECT count(*) AS n FROM {}').format(
            sql.Identifier('public', name))).fetchone()['n'] for name in tables}
        heads = conn.execute("SELECT bucket_uri,lane,dataset,commit_id FROM lake_commits WHERE state='COMMITTED' "
                             "AND NOT EXISTS(SELECT 1 FROM lake_commits child WHERE child.parent_id=lake_commits.commit_id "
                             "AND child.state='COMMITTED') ORDER BY bucket_uri,lane,dataset").fetchall()
        pending = conn.execute("SELECT manifest FROM lake_commits WHERE state='PENDING'").fetchall()
        inputs = conn.execute('SELECT local_path FROM lake_local_inputs ORDER BY local_path').fetchall()
        result = {'schema_version': 1, 'state': 'WRITE_FENCE_HELD', 'table_counts': counts,
                  'schema_versions': [r['version'] for r in conn.execute('SELECT version FROM platform_schema ORDER BY version')],
                  'lake_heads': heads, 'pending_manifests': [r['manifest'] for r in pending],
                  'local_inputs': [r['local_path'] for r in inputs]}
        print(json.dumps(result), flush=True)
        # A vanished host driver closes stdin and releases the database locks.
        if select.select([sys.stdin], [], [], 1800)[0]:
            sys.stdin.read(1)
        else:
            raise RuntimeError('BACKUP_WRITE_FENCE_EXPIRED')


if __name__ == '__main__':
    main()
