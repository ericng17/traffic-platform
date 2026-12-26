import threading
import time
from datetime import datetime, timezone

import pytest

from test_lake import settings_for
from traffic_platform.contracts import ImageEvent
from traffic_platform.lake_job import run_job

pytestmark = pytest.mark.integration


def test_recurring_job_does_not_migrate_when_schema_is_current(integration_store, monkeypatch):
    store = integration_store
    monkeypatch.setattr(type(store), 'migrate', lambda _: pytest.fail('schema is already current'))
    with store.connect() as conn:
        conn.execute('LOCK TABLE outbox,count_events,minute_features,forecasts IN ROW EXCLUSIVE MODE')
        started = time.monotonic()
        store.ensure_schema()
    assert time.monotonic() - started < 0.7


def test_missing_or_changed_schema_is_migrated_once(integration_store):
    store = integration_store
    with store.connect() as conn:
        conn.execute('DROP TABLE platform_schema_applied')
    assert not store.schema_current()
    store.ensure_schema()
    assert store.schema_current()
    with store.connect() as conn:
        conn.execute("UPDATE platform_schema_applied SET sha256='older-release'")
    assert not store.schema_current()
    store.ensure_schema()
    assert store.schema_current()


def test_blocked_migration_gives_up_and_lets_writers_continue(integration_store, tmp_path):
    store, settings = integration_store, settings_for(integration_store, tmp_path)
    errors, delays = [], []

    def migrate():
        try:
            store.migrate(attempts=3, pause=0.2)
        except RuntimeError as error:
            errors.append(str(error))

    with store.connect() as conn:  # A long retention transaction has only read count_events so far.
        conn.execute('SELECT 1 FROM count_events LIMIT 1')
        worker = threading.Thread(target=migrate)
        worker.start()
        index = 0
        while worker.is_alive():
            started = time.monotonic()
            store.publish_image(settings, ImageEvent(
                image_id=f'image-{index}', camera_id='camera', image_uri='file:///image.jpg',
                captured_at=datetime.fromtimestamp(1800000000 + index, timezone.utc)))
            delays.append(time.monotonic() - started)
            index += 1
            time.sleep(0.05)
        worker.join()
        # The retention transaction itself was never chosen as a deadlock victim.
        conn.execute("DELETE FROM outbox WHERE event_id='absent'")
    assert errors and errors[0].startswith('SCHEMA_MIGRATION_LOCK_BUSY')
    assert max(delays) < 2


def test_overlapping_lake_job_is_skipped(integration_store, tmp_path):
    store, settings = integration_store, settings_for(integration_store, tmp_path)
    with store.connect() as conn:
        conn.execute("SELECT pg_advisory_lock(hashtext('lake-job:live'))")
        assert run_job(store, settings)['skipped'] == 'LAKE_JOB_ALREADY_RUNNING'
        assert conn.execute('SELECT count(*) AS n FROM lake_jobs').fetchone()['n'] == 0
    assert 'job_id' in run_job(store, settings)
