import hmac
import time
from datetime import datetime
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Header, HTTPException, Query
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Gauge, generate_latest
from starlette.responses import Response

from .contracts import ImageEvent
from .settings import Settings
from .store import Store


def create_app(settings=None, store=None):
    settings = settings or Settings.env()
    store = store or Store(settings.database_url)

    @asynccontextmanager
    async def lifespan(app):
        # Migrations are an explicit deployment step, not an API-side startup race.
        yield

    app = FastAPI(title="Traffic forecast platform", version="0.1.0", lifespan=lifespan)

    def authenticated(authorization: str | None = Header(default=None)):
        if settings.api_token:
            expected = "Bearer " + settings.api_token
            if authorization is None or not hmac.compare_digest(authorization, expected):
                raise HTTPException(401, "Bearer token required")

    @app.get("/health/live")
    def live():
        return {"status": "ok"}

    @app.get("/health/ready")
    def ready():
        try:
            with store.connect() as conn:
                conn.execute("SELECT version FROM platform_schema").fetchone()
        except Exception:
            raise HTTPException(503, "database or migrations unavailable") from None
        return {"status": "ok"}

    @app.post("/images", status_code=202, dependencies=[Depends(authenticated)])
    def images(image: ImageEvent):
        try:
            created = store.publish_image(settings, image)
        except ValueError as error:
            raise HTTPException(409, str(error)) from None
        return {"image_id": image.image_id, "queued": created, "indexed": True}

    @app.get('/images', dependencies=[Depends(authenticated)])
    def image_records(camera_id: str, start: datetime, stop: datetime,
                      limit: int = Query(default=100, ge=1, le=1000),
                      after_time: datetime | None = None, after_image_id: str | None = None):
        from .live_image_index import query
        if (after_time is None) != (after_image_id is None):
            raise HTTPException(422, 'Both pagination cursor fields are required')
        try:
            return query(store, settings.lane, camera_id, start, stop, limit,
                         (after_time, after_image_id) if after_time else None)
        except ValueError as error:
            raise HTTPException(422, str(error)) from None

    @app.get("/status", dependencies=[Depends(authenticated)])
    def status():
        return store.status(settings.lane)

    @app.get("/models", dependencies=[Depends(authenticated)])
    def models():
        with store.connect() as conn:
            return conn.execute(
                "SELECT deployment_id,model_id,graph_id,detector_id,max(origin) AS latest_origin "
                "FROM forecasts WHERE lane=%s GROUP BY deployment_id,model_id,graph_id,detector_id",
                (settings.lane,),
            ).fetchall()

    @app.get("/forecasts/latest", dependencies=[Depends(authenticated)])
    def forecast(deployment_id: str | None = None, camera_id: str | None = None,
                 horizon: int | None = Query(default=None, ge=1)):
        with store.connect() as conn:
            row = conn.execute(
                "SELECT result,issued_at FROM forecasts WHERE lane=%s AND (%s::text IS NULL OR deployment_id=%s) "
                "ORDER BY origin DESC,issued_at DESC LIMIT 1", (settings.lane, deployment_id, deployment_id),
            ).fetchone()
        if not row:
            raise HTTPException(404, "No forecast yet; inspect /status and forecast worker logs")
        result = row["result"]
        if camera_id is not None:
            if camera_id not in result["node_ids"]:
                raise HTTPException(404, "Camera is outside this model graph")
            j = result["node_ids"].index(camera_id)
            result["node_ids"] = [camera_id]
            result["counts"] = [[step[j]] for step in result["counts"]]
            result["total_vehicles"] = [[step[j]] for step in result["total_vehicles"]]
        if horizon is not None:
            if horizon not in result["horizon_minutes"]:
                raise HTTPException(422, "Horizon is outside this model output")
            j = result["horizon_minutes"].index(horizon)
            result["horizon_minutes"] = [horizon]
            result["counts"] = [result["counts"][j]]
            result["total_vehicles"] = [result["total_vehicles"][j]]
        result["issued_at"] = row["issued_at"].isoformat()
        result["data_age_seconds"] = max(0, time.time() - result["origin"])
        result["stale"] = result["data_age_seconds"] > 180
        return result

    @app.get("/metrics", dependencies=[Depends(authenticated)])
    def metrics():
        status = store.status(settings.lane)
        registry = CollectorRegistry()
        for key in ("pending_events", "pending_minutes", "dead_letters"):
            Gauge("traffic_" + key, key, registry=registry).set(status[key])
        for key in ("latest_minute_end", "latest_forecast_origin"):
            if status[key] is not None:
                Gauge("traffic_" + key + "_age_seconds", key, registry=registry).set(
                    max(0, time.time() - status[key]))
        return Response(generate_latest(registry), media_type=CONTENT_TYPE_LATEST)

    @app.get('/lake/datasets', dependencies=[Depends(authenticated)])
    def lake_datasets():
        with store.connect() as conn:
            return conn.execute('SELECT * FROM lake_datasets ORDER BY name').fetchall()

    @app.get('/lake/commits', dependencies=[Depends(authenticated)])
    def lake_commits(dataset: str, limit: int = Query(default=20, ge=1, le=100)):
        with store.connect() as conn:
            return conn.execute("SELECT commit_id,dataset,lane,bucket_uri,parent_id,manifest_key,"
                                "manifest_sha256,committed_at FROM lake_commits WHERE dataset=%s "
                                "AND lane=%s AND state='COMMITTED' ORDER BY committed_at DESC LIMIT %s",
                                (dataset, settings.lane, limit)).fetchall()

    @app.get('/lake/files', dependencies=[Depends(authenticated)])
    def lake_files(commit_id: str):
        from .lake_catalog import files
        with store.connect() as conn:
            valid = conn.execute("SELECT 1 FROM lake_commits WHERE commit_id=%s AND lane=%s "
                                 "AND state='COMMITTED'", (commit_id, settings.lane)).fetchone()
            if not valid:
                raise HTTPException(404, 'Committed snapshot not found')
            return files(conn, commit_id)

    @app.get('/lake/jobs', dependencies=[Depends(authenticated)])
    def lake_jobs():
        with store.connect() as conn:
            return conn.execute('SELECT * FROM lake_jobs WHERE lane=%s ORDER BY job_id DESC LIMIT 20',
                                (settings.lane,)).fetchall()

    @app.get('/lake/images', dependencies=[Depends(authenticated)])
    def lake_images(inventory_id: str, camera_id: str, start: datetime, stop: datetime,
                    limit: int = Query(default=100, ge=1, le=1000),
                    after_time: datetime | None = None, after_image_id: str | None = None):
        from .image_index import ImageIndex
        if (after_time is None) != (after_image_id is None):
            raise HTTPException(422, 'Both pagination cursor fields are required')
        try:
            return ImageIndex(store, settings).query(inventory_id, camera_id, start, stop, limit,
                                                     (after_time, after_image_id) if after_time else None)
        except KeyError:
            raise HTTPException(404, 'Committed image inventory not found')
        except ValueError as error:
            raise HTTPException(422, str(error))

    from .forecast_dashboard import attach
    attach(app, store, settings, authenticated)
    return app
