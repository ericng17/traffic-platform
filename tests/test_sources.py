import hashlib

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from PIL import Image

from traffic_platform.contracts import ImageEvent
from traffic_platform.sources import SourceCache


def test_embedded_parquet_row_index_across_row_groups(tmp_path):
    picture = tmp_path / "red.jpg"
    Image.new("RGB", (20, 10), "red").save(picture)
    payload = picture.read_bytes()
    parquet = tmp_path / "shard.parquet"
    pq.write_table(pa.table({"image": [{"bytes": payload}] * 5}), parquet, row_group_size=2)
    event = ImageEvent(image_id="i", camera_id="c", captured_at="2026-12-05T10:00:00Z",
                       image_uri=str(parquet), image_sha256=hashlib.sha256(payload).hexdigest(),
                       row_index=4, image_column="image")
    assert SourceCache(tmp_path / "cache").image(event).size == (20, 10)
    changed = event.model_copy(update={"image_sha256": "a" * 64})
    with pytest.raises(ValueError, match="CHECKSUM"):
        SourceCache(tmp_path / "cache").image(changed)
