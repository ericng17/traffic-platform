"""Immutable Parquet exports; HF sync is a separate operation from Spark checkpoints."""

import os
import tempfile
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from .contracts import digest

TEXT = pa.string()
INT = pa.int64()
TIME = pa.timestamp("us", tz="UTC")
COUNTS = pa.list_(pa.float64())
SCHEMAS = {
    "count_events": pa.schema([
        ("lane", TEXT), ("event_id", TEXT), ("image_id", TEXT), ("camera_id", TEXT),
        ("detector_id", TEXT), ("captured_at", TIME), ("minute_end", INT), ("status", TEXT),
        ("counts", COUNTS), ("error", TEXT), ("payload", TEXT), ("archived", pa.bool_()), ("created_at", TIME),
    ]),
    "minute_features": pa.schema([
        ("lane", TEXT), ("camera_id", TEXT), ("detector_id", TEXT), ("minute_end", INT),
        ("revision", INT), ("counts", COUNTS), ("valid_images", INT), ("error_images", INT),
        ("span_seconds", pa.float64()), ("eligible", pa.bool_()), ("archived", pa.bool_()), ("updated_at", TIME),
    ]),
    "forecasts": pa.schema([
        ("deployment_id", TEXT), ("lane", TEXT), ("origin", INT), ("model_id", TEXT), ("graph_id", TEXT),
        ("detector_id", TEXT), ("input_sha256", TEXT), ("result", TEXT),
        ("archived", pa.bool_()), ("issued_at", TIME),
    ]),
}


def atomic_parquet(path, rows, schema=None):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, suffix=".partial", delete=False) as stream:
        temp = Path(stream.name)
    try:
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), temp, compression="zstd")
        with open(temp, "rb") as stream:
            os.fsync(stream.fileno())
        os.replace(temp, path)
    finally:
        temp.unlink(missing_ok=True)


def save_input(root, deployment, origin, checksum, tensor):
    path = root / "gold" / "forecast_inputs" / deployment / str(origin) / (checksum + ".npz")
    path.parent.mkdir(parents=True, exist_ok=True)
    if not path.exists():
        with tempfile.NamedTemporaryFile(dir=path.parent, suffix=".npz", delete=False) as stream:
            temp = Path(stream.name)
        try:
            np.savez_compressed(temp, inputs=tensor)
            with open(temp, "rb") as stream:
                os.fsync(stream.fileno())
            os.replace(temp, path)
        finally:
            temp.unlink(missing_ok=True)
    return path


def export_once(store, settings, batch_size=5000):
    root = Path(settings.lake_dir)
    total = 0
    with store.connect() as conn:
        # One exporter per lane; batch claims are locked until the durable file is renamed.
        conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", ("lake:" + settings.lane,))
        for table, keys, zone in (
            ("count_events", ["event_id"], "silver/counts"),
            ("minute_features", ["camera_id", "detector_id", "minute_end", "revision"], "silver/minutes"),
            ("forecasts", ["deployment_id", "origin"], "gold/forecasts"),
        ):
            rows = conn.execute(f"SELECT * FROM {table} WHERE lane=%s AND NOT archived "
                                f"ORDER BY {','.join(keys)} LIMIT %s FOR UPDATE SKIP LOCKED",
                                (settings.lane, batch_size)).fetchall()
            if not rows:
                continue
            identity = digest([[row[k] for k in keys] for row in rows])
            # JSON objects are serialized as JSON strings to keep a stable Arrow schema across model sizes.
            from .contracts import canonical
            export = [{k: canonical(v) if isinstance(v, dict) else v for k, v in row.items()} for row in rows]
            atomic_parquet(root / zone / settings.lane / (identity + ".parquet"), export, SCHEMAS[table])
            with conn.cursor() as cursor:
                cursor.executemany(f"UPDATE {table} SET archived=true WHERE lane=%s AND "
                                   + " AND ".join(k + "=%s" for k in keys),
                                   [(settings.lane, *(row[k] for k in keys)) for row in rows])
            total += len(rows)
    return total
