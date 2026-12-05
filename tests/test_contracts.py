from datetime import datetime, timezone

import pytest

from traffic_platform.contracts import CountEvent, ImageEvent, digest, from_legacy, minute_end


def test_minute_boundary_is_left_closed():
    assert minute_end("2026-12-05T10:00:00Z") == int(datetime(2026, 12, 5, 10, 1, tzinfo=timezone.utc).timestamp())
    assert minute_end("2026-12-05T17:00:59+07:00") == minute_end("2026-12-05T10:00:00Z")


def test_zero_is_valid_and_error_is_not_zero():
    base = dict(event_id=digest(["i", "d"]), image_id="i", detector_id="d",
                camera_id="c", captured_at="2026-12-05T10:00:00Z")
    assert CountEvent(**base, status="ok", counts=[0, 0, 0, 0]).counts == (0, 0, 0, 0)
    assert CountEvent(**base, status="error", counts=None, error="decode").counts is None
    for values in ([0, -1, 0, 0], [float("nan"), 0, 0, 0], None):
        with pytest.raises(ValueError):
            CountEvent(**base, status="ok", counts=values)
    with pytest.raises(ValueError):
        CountEvent(**base, status="error", counts=[0, 0, 0, 0], error="decode")


def test_pinned_sources_and_legacy_identity():
    row = dict(source_image_id="legacy-id", camera_id="camera", observed_at="2026-12-05T10:00:00Z",
               shard_uri="hf://datasets/owner/data@" + "a" * 40 + "/shard.parquet",
               row_index=5, image_column="image", source_checksum="b" * 64)
    event = from_legacy(row)
    assert event.image_id == "legacy-id" and event.row_index == 5 and event.image_sha256 == "b" * 64
    with pytest.raises(ValueError, match="commit"):
        ImageEvent(image_id="i", camera_id="c", captured_at="2026-12-05T10:00:00Z",
                   image_uri="hf://datasets/owner/data@main/image.jpg")
    with pytest.raises(ValueError, match="SHA256"):
        ImageEvent(image_id="i", camera_id="c", captured_at="2026-12-05T10:00:00Z",
                   image_uri="hf://buckets/owner/images/image.jpg")


def test_reject_naive_time_and_changed_event_identity():
    with pytest.raises(ValueError, match="timezone"):
        ImageEvent(image_id="i", camera_id="c", captured_at="2026-12-05T10:00:00", image_uri="/image.jpg")
    with pytest.raises(ValueError, match="event_id"):
        CountEvent(event_id="a" * 64, image_id="i", detector_id="d", camera_id="c",
                   captured_at="2026-12-05T10:00:00Z", status="ok", counts=[1, 2, 3, 4])
