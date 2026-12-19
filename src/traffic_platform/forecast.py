import json
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
from psycopg.types.json import Jsonb

from .contracts import CLASSES, digest


def run_once(store, settings, bundle, now=None):
    m = bundle.manifest
    nodes = m["node_ids"]
    deployment_id = digest([settings.lane, m["model_id"], m["detector_id"]])
    now = time.time() if now is None else now
    cutoff = int((now - settings.finalize_delay_seconds) // 60) * 60
    with store.connect() as conn:
        # More than one replica is safe: one deployment advances serially.
        conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (deployment_id,))
        seen_at = conn.execute("SELECT clock_timestamp() AS t").fetchone()["t"]
        latest = conn.execute(
            "SELECT max(minute_end) AS t FROM minute_features WHERE lane=%s AND detector_id=%s "
            "AND camera_id=ANY(%s) AND minute_end<=%s", (settings.lane, m["detector_id"], nodes, cutoff),
        ).fetchone()["t"]
        if latest is None or latest <= m["bootstrap_clock"]:
            return {"state": "waiting_for_new_features", "deployment_id": deployment_id}
        saved = conn.execute("SELECT state FROM forecast_state WHERE deployment_id=%s",
                             (deployment_id,)).fetchone()
        state = saved["state"] if saved else None
        if state:
            corrected = conn.execute(
                "SELECT 1 FROM minute_features WHERE lane=%s AND detector_id=%s AND camera_id=ANY(%s) "
                "AND minute_end>%s AND minute_end<=%s AND updated_at>%s LIMIT 1",
                (settings.lane, m["detector_id"], nodes, m["bootstrap_clock"], state["clock"], state["seen_at"]),
            ).fetchone()
            if corrected:
                # Reconstruct causal filter state after late corrections; issued forecasts stay immutable.
                state = None
        if state is None:
            state = dict(bundle.bootstrap)
            state["chain"] = digest([m["model_id"], "bootstrap"])
        processor = bundle.preprocessor(state["filter"])
        history = m["kwargs"]["history"]
        window, qualities = list(state["window"]), list(state["quality"])
        rows = conn.execute(
            "SELECT camera_id,minute_end,counts,eligible,revision FROM minute_features "
            "WHERE lane=%s AND detector_id=%s AND camera_id=ANY(%s) "
            "AND minute_end>%s AND minute_end<=%s ORDER BY minute_end,camera_id",
            (settings.lane, m["detector_id"], nodes, state["clock"], latest),
        ).fetchall()
        if not rows and state["clock"] == latest:
            return {"state": "up_to_date", "deployment_id": deployment_id, "origin": latest}
        grouped = {}
        for row in rows:
            grouped.setdefault(row["minute_end"], {})[row["camera_id"]] = row
        node_index = {node: i for i, node in enumerate(nodes)}
        chain = state["chain"]
        for tick in range(state["clock"] + 60, int(latest) + 1, 60):
            observed = np.full((len(nodes), 4), np.nan)
            current = grouped.get(tick, {})
            for node, row in current.items():
                if row["counts"] is not None:
                    observed[node_index[node]] = row["counts"]
            x, quality = processor.step(tick, observed)
            window.append(x.tolist())
            qualities.append(quality.tolist())
            window, qualities = window[-history:], qualities[-history:]
            chain = digest([chain, tick, sorted((node, row["revision"], row["counts"], row["eligible"])
                                                for node, row in current.items())])
        state = {"filter": processor.snapshot(), "window": window, "quality": qualities,
                 "clock": int(latest), "chain": chain, "seen_at": seen_at.isoformat()}
        exists = conn.execute("SELECT 1 FROM forecasts WHERE deployment_id=%s AND origin=%s",
                              (deployment_id, latest)).fetchone()
        result = {"state": "up_to_date", "deployment_id": deployment_id, "origin": latest}
        if not exists and processor.age.min() <= 30:
            counts, tensor_sha, tensor = bundle.predict(window, qualities, origin=int(latest))
            from .lake import save_input
            input_path = save_input(Path(settings.lake_dir), deployment_id, latest, tensor_sha, tensor)
            current = grouped.get(latest, {})
            result = {
                "schema_version": 1, "state": "forecast", "deployment_id": deployment_id,
                "model_kind": m["kind"], "model_id": m["model_id"], "graph_id": m["graph_id"],
                "detector_id": m["detector_id"], "fixture": m["fixture"],
                "origin": int(latest), "origin_utc": datetime.fromtimestamp(latest, timezone.utc).isoformat(),
                "node_ids": nodes, "class_order": CLASSES,
                "horizon_minutes": list(range(1, counts.shape[0] + 1)),
                "counts": counts.tolist(), "total_vehicles": counts.sum(axis=-1).tolist(),
                "input_sha256": tensor_sha, "input_chain_sha256": chain,
                "input_archive": str(input_path),
                "quality": {"missing_nodes": int((processor.age > 0).sum()),
                            "max_gap_minutes": int(processor.age.max()),
                            "history_observed_fraction": float(np.asarray(qualities)[:, :, 0].mean()),
                            "warmup": bool(m.get('binding') and latest <
                                           int(datetime.fromisoformat(m['binding']['live_start']).timestamp())
                                           + history * 60),
                            "eligible_nodes_latest": sum(bool(row["eligible"]) for row in current.values()),
                            "degraded": bool((processor.age > 0).any()
                                             or sum(bool(row["eligible"]) for row in current.values()) < len(nodes))},
            }
            conn.execute(
                "INSERT INTO forecasts(deployment_id,lane,origin,model_id,graph_id,detector_id,input_sha256,"
                "result) VALUES(%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                (deployment_id, settings.lane, latest, m["model_id"], m["graph_id"], m["detector_id"],
                 tensor_sha, Jsonb(result)),
            )
        conn.execute(
            "INSERT INTO forecast_state(deployment_id,lane,last_minute_end,state) VALUES(%s,%s,%s,%s) "
            "ON CONFLICT(deployment_id) DO UPDATE SET last_minute_end=excluded.last_minute_end,"
            "state=excluded.state,updated_at=now()", (deployment_id, settings.lane, latest, Jsonb(state)),
        )
        return result


def run(store, settings, bundle, once=False):
    return run_many(store, settings, [bundle], once)


def run_many(store, settings, bundles, once=False):
    ids = [bundle.manifest['model_id'] for bundle in bundles]
    if not ids or len(set(ids)) != len(ids):
        raise ValueError('FORECAST_REQUIRES_DISTINCT_BUNDLES')
    while True:
        results = []
        for bundle in bundles:
            result = run_once(store, settings, bundle)
            results.append(result)
            print(json.dumps({**{k: result[k] for k in ('state', 'deployment_id', 'origin') if k in result},
                              'model_kind': bundle.manifest['kind']}), flush=True)
        if once:
            return results[0] if len(results) == 1 else results
        time.sleep(settings.poll_seconds)
