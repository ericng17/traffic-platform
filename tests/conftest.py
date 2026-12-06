import os
from urllib.parse import urlsplit

import pytest


@pytest.fixture
def integration_store():
    if os.getenv("RUN_INTEGRATION") != "1":
        pytest.skip("set RUN_INTEGRATION=1 and PLATFORM_TEST_DATABASE_URL for isolated services")
    import psycopg
    from psycopg import sql
    from traffic_platform.store import Store
    uri = os.environ["PLATFORM_TEST_DATABASE_URL"]
    name = urlsplit(uri).path.lstrip("/")
    if not name.endswith("_test"):
        raise ValueError("integration database must end in _test; existing datasets are never truncated")
    admin = uri.rsplit("/", 1)[0] + "/postgres"
    with psycopg.connect(admin, autocommit=True) as conn:
        if not conn.execute("SELECT 1 FROM pg_database WHERE datname=%s", (name,)).fetchone():
            conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    store = Store(uri)
    store.migrate()
    with store.connect() as conn:
        conn.execute("TRUNCATE outbox,count_events,dirty_minutes,minute_features,forecasts,"
                     "forecast_state,dead_letters,source_parts,lake_commit_objects,lake_objects,"
                     "lake_commits,lake_datasets,lake_sources,lake_jobs,lake_sealed_minutes,lake_local_inputs")
    return store
