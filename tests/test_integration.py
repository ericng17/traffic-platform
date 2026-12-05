import json
import time
import uuid
from dataclasses import replace
from datetime import datetime, timezone

import numpy as np
import pytest
from fastapi.testclient import TestClient

from traffic_platform.api import create_app
from traffic_platform.bus import dispatch_once, init_topics
from traffic_platform.contracts import CountEvent, canonical, digest
from traffic_platform.settings import Settings
from traffic_platform.sources import SourceCache, manifest_rows, publish_manifest

pytestmark = pytest.mark.integration


def event(image="image", second=5, counts=(2, 0, 1, 0), status="ok"):
    return CountEvent(event_id=digest([image, "detector"]), image_id=image, camera_id="camera",
                      detector_id="detector", captured_at=datetime.fromtimestamp(1800000000 + second, timezone.utc),
                      status=status, counts=counts if status == "ok" else None,
                      error="decode" if status == "error" else None)


def minute(camera="camera", detector="detector", origin=1800000060, revision=2, values=(2, 0, 1, 0)):
    return dict(camera_id=camera, detector_id=detector, minute_end=origin, revision=revision,
                two_wheel=values[0], bus=values[1], car=values[2], truck=values[3],
                valid_images=revision, error_images=0, span_seconds=20., eligible=True)


def test_database_retries_collisions_and_late_updates(integration_store):
    store = integration_store
    payload = event().model_dump(mode="json")
    store.ingest_counts("live", [payload, payload, {"broken": True}])
    with store.connect() as conn:
        assert conn.execute("SELECT count(*) AS n FROM count_events").fetchone()["n"] == 1
        assert conn.execute("SELECT count(*) AS n FROM dead_letters").fetchone()["n"] == 1
    with pytest.raises(ValueError, match="COLLISION"):
        store.ingest_counts("live", [event(counts=(99, 0, 1, 0)).model_dump(mode="json")])
    store.ingest_counts("live", [event("second", 25).model_dump(mode="json")])
    store.save_minutes("live", [minute()])
    with store.connect() as conn:
        assert conn.execute("SELECT count(*) AS n FROM dirty_minutes").fetchone()["n"] == 0
    store.ingest_counts("live", [event("late", 45, (5, 0, 1, 0)).model_dump(mode="json")])
    # An old aggregate must not clear the dirty key after a newer observation arrives.
    store.save_minutes("live", [minute()])
    with store.connect() as conn:
        assert conn.execute("SELECT count(*) AS n FROM dirty_minutes").fetchone()["n"] == 1
    store.save_minutes("live", [minute(revision=3, values=(3, 0, 1, 0))])
    store.save_minutes("live", [minute(revision=2)])
    with store.connect() as conn:
        row = conn.execute("SELECT revision,counts FROM minute_features").fetchone()
        assert row["revision"] == 3 and row["counts"][0] == 3


def test_failed_kafka_delivery_keeps_outbox_pending(integration_store):
    class FailedProducer:
        def produce(self, *args, **kwargs):
            pass

        def poll(self, timeout):
            pass

        def flush(self, timeout):
            return 1

    store = integration_store
    settings = Settings(database_url=store.database_url)
    with store.connect() as conn:
        store.enqueue(conn, "live", "fixture", "fixture", "camera", {"value": 1})
    with pytest.raises(RuntimeError, match="delivery failed"):
        dispatch_once(store, settings, FailedProducer())
    assert store.status("live")["pending_events"] == 1


def receive(settings, kind, wanted, identity):
    from confluent_kafka import Consumer
    consumer = Consumer({"bootstrap.servers": settings.kafka_servers, "group.id": "test-" + uuid.uuid4().hex,
                         "auto.offset.reset": "earliest", "enable.auto.commit": False})
    consumer.subscribe([settings.topic(kind)])
    found = {}
    deadline = time.monotonic() + 40
    try:
        while set(found) != wanted and time.monotonic() < deadline:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(str(message.error()))
            payload = json.loads(message.value())
            if payload[identity] in wanted:
                found[payload[identity]] = payload
    finally:
        consumer.close()
    assert set(found) == wanted
    return list(found.values())


def test_144_camera_transport_forecast_api_and_archive(integration_store, tmp_path):
    pytest.importorskip("torch")
    from traffic_platform.bundles import Bundle
    from traffic_platform.contracts import ImageEvent
    from traffic_platform.fixtures import make_fixture
    from traffic_platform.forecast import run_once
    from traffic_platform.lake import export_once
    from traffic_platform.streaming import ingest_partition
    from traffic_platform.worker import FixtureDetector, process_images
    store = integration_store
    settings = Settings(database_url=store.database_url, lake_dir=str(tmp_path / "lake"), api_token="test-token")
    init_topics(settings)
    origin = int(time.time() // 60) * 60 - 120
    fixture = tmp_path / "fixture"
    make_fixture(fixture, 144, clock=origin - 60)
    bundle = Bundle(fixture / "bundle", allow_fixture=True)
    manifest = fixture / "ready.jsonl"
    assert publish_manifest(store, settings, str(manifest)) == 288
    assert publish_manifest(store, settings, str(manifest)) == 0
    expected = {row["image_id"] for row in manifest_rows(manifest)}
    while dispatch_once(store, settings):
        pass
    images = [ImageEvent.model_validate(row) for row in receive(settings, "images", expected, "image_id")]
    assert process_images(store, settings, FixtureDetector(), images, SourceCache(tmp_path / "cache")) == 288
    # Retry after a worker crash does not enqueue new count events.
    process_images(store, settings, FixtureDetector(), images, SourceCache(tmp_path / "cache"))
    while dispatch_once(store, settings):
        pass
    count_ids = {digest([image, "fixture-v1"]) for image in expected}
    counts = receive(settings, "counts", count_ids, "event_id")
    ingest_partition(({"value": canonical(row)} for row in counts), store.database_url, settings.lane)
    ingest_partition(({"value": canonical(row)} for row in counts), store.database_url, settings.lane)
    with store.connect() as conn:
        assert conn.execute("SELECT count(*) AS n FROM count_events").fetchone()["n"] == 288
    # Golden minute rows bridge the deliberately unexecuted Spark boundary on the laptop.
    # test_real_spark_minute_aggregation checks that boundary separately on VPS/CI.
    golden = [minute(node, "fixture-v1", origin) for node in bundle.manifest["node_ids"]]
    store.save_minutes("live", golden)
    first = run_once(store, settings, bundle, now=origin + 120)
    assert first["state"] == "forecast" and len(first["node_ids"]) == 144
    assert first["quality"]["degraded"] is False
    assert run_once(store, settings, bundle, now=origin + 120)["state"] == "up_to_date"
    # A late correction rebuilds filter/history state but never changes an issued forecast.
    late = CountEvent(event_id=digest(["late", "fixture-v1"]), image_id="late", camera_id="camera-001",
                      detector_id="fixture-v1", captured_at=datetime.fromtimestamp(origin - 15, timezone.utc),
                      status="ok", counts=(5, 0, 4, 0))
    store.ingest_counts("live", [late.model_dump(mode="json")])
    store.save_minutes("live", [minute("camera-001", "fixture-v1", origin, 3, (3, 0, 2, 0))])
    run_once(store, settings, bundle, now=origin + 120)
    with store.connect() as conn:
        result = conn.execute("SELECT result FROM forecasts").fetchone()["result"]
        assert result["input_sha256"] == first["input_sha256"]
    store.save_minutes("live", [minute("camera-001", "fixture-v1", origin + 60, 1)])
    second = run_once(store, settings, bundle, now=origin + 180)
    assert second["quality"]["missing_nodes"] == 143
    archived = np.load(second["input_archive"])["inputs"]
    assert archived[0, 0, -2, 0] == pytest.approx(1.)  # corrected 3 minus training mean 2
    api = TestClient(create_app(settings, store))
    assert api.get("/health/ready").status_code == 200
    assert api.get("/status").status_code == 401
    headers = {"Authorization": "Bearer test-token"}
    selected = api.get("/forecasts/latest?camera_id=camera-144&horizon=2", headers=headers)
    assert selected.status_code == 200
    assert selected.json()["node_ids"] == ["camera-144"]
    assert np.asarray(selected.json()["counts"]).shape == (1, 1, 4)
    assert api.get("/forecasts/latest?camera_id=unknown", headers=headers).status_code == 404
    assert api.get("/metrics", headers=headers).status_code == 200
    assert export_once(store, settings) > 0
    assert export_once(store, settings) == 0
    assert list((tmp_path / "lake").rglob("*.parquet"))
    assert len(list((tmp_path / "lake").rglob("*.npz"))) == 2


def test_live_backfill_isolation(integration_store):
    store = integration_store
    payload = event().model_dump(mode="json")
    for lane in ("live", "backfill"):
        store.ingest_counts(lane, [payload])
        store.save_minutes(lane, [minute(revision=1)])
    settings = Settings(database_url=store.database_url)
    assert settings.topic("counts") != replace(settings, lane="backfill").topic("counts")
    with store.connect() as conn:
        assert conn.execute("SELECT count(*) AS n FROM count_events").fetchone()["n"] == 2
        assert conn.execute("SELECT count(*) AS n FROM minute_features").fetchone()["n"] == 2


def test_legacy_import_and_explicit_archive_replay(integration_store, tmp_path, monkeypatch):
    import sys
    import pyarrow as pa
    import pyarrow.parquet as pq
    from traffic_platform.cli import main
    from traffic_platform.lake import export_once
    store = integration_store
    monkeypatch.setenv("DATABASE_URL", store.database_url)
    monkeypatch.setenv("LANE", "live")
    old = tmp_path / "legacy.parquet"
    pq.write_table(pa.Table.from_pylist([{
        "source_image_id": "legacy-image", "camera_id": "c", "status": "ok",
        "observed_at": datetime(2026, 12, 5, tzinfo=timezone.utc), "max_det_reached": True,
        "count_2wheel": 0, "count_bus": 0, "count_car": 0, "count_truck": 0,
    }]), old)
    for _ in range(2):
        monkeypatch.setattr(sys, "argv", ["traffic-platform", "import-counts", "--parquet", str(old),
                                          "--detector-id", "legacy"])
        main()
    with store.connect() as conn:
        queued = conn.execute("SELECT payload FROM outbox").fetchall()
    assert len(queued) == 1 and queued[0]["payload"]["max_det_reached"] is True
    assert queued[0]["payload"]["counts"] == [0., 0., 0., 0.]
    store.ingest_counts("live", [queued[0]["payload"]])
    settings = Settings(database_url=store.database_url, lake_dir=str(tmp_path / "lake"))
    assert export_once(store, settings) == 1
    archive = next((tmp_path / "lake").rglob("*.parquet"))
    for _ in range(2):
        monkeypatch.setattr(sys, "argv", ["traffic-platform", "replay-counts", "--parquet", str(archive),
                                          "--replay-id", "restore-01"])
        main()
    with store.connect() as conn:
        assert conn.execute("SELECT count(*) AS n FROM outbox").fetchone()["n"] == 2
