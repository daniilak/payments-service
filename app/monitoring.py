import asyncio
import logging
from collections.abc import Awaitable, Callable
from pathlib import Path
from time import perf_counter

from alembic.script import ScriptDirectory
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Counter, Gauge, Histogram, generate_latest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine
from starlette.middleware.base import RequestResponseEndpoint

from app.view.api.auth import api_key_dependency

logger = logging.getLogger(__name__)

Check = Callable[[], Awaitable[bool]]
Collect = Callable[[CollectorRegistry], Awaitable[None]]


async def collect_storage(engine: AsyncEngine, registry: CollectorRegistry) -> None:
    async with engine.connect() as db:
        row = (
            await db.execute(
                text("""
            SELECT count(*) FILTER (WHERE failed_at IS NULL) AS waiting,
                   count(*) FILTER (WHERE failed_at IS NOT NULL) AS quarantined,
                   extract(epoch FROM now() - min(created_at) FILTER (WHERE failed_at IS NULL)) AS lag
            FROM outbox WHERE published_at IS NULL
        """)
            )
        ).one()
        Gauge("payments_outbox_pending", "Unpublished events awaiting delivery", registry=registry).set(row.waiting)
        Gauge("payments_outbox_failed", "Events requiring intervention", registry=registry).set(row.quarantined)
        Gauge("payments_outbox_age_seconds", "Oldest pending event age", registry=registry).set(max(0, row.lag or 0))
        states = Gauge("payments_webhooks", "Stored delivery outcomes", ["state"], registry=registry)
        for state in ("pending", "retry", "delivered", "rejected"):
            states.labels(state).set(0)
        for state, count in await db.execute(text("SELECT webhook_state, count(*) FROM processing GROUP BY 1")):
            states.labels(state).set(count)


def install_monitoring(
    app: FastAPI,
    api_key: str,
    engine: AsyncEngine,
    *,
    check: Check | None = None,
    collect: Collect | None = None,
) -> CollectorRegistry:
    head = ScriptDirectory(str(Path(__file__).resolve().parents[1] / "alembic")).get_current_head()
    registry = CollectorRegistry()
    calls = Counter("payments_http_requests", "HTTP requests", ["route", "status"], registry=registry)
    latency = Histogram("payments_http_duration_seconds", "Request duration", ["route"], registry=registry)

    @app.middleware("http")
    async def observe(request: Request, call_next: RequestResponseEndpoint) -> Response:
        started = perf_counter()
        status = 500
        try:
            response = await call_next(request)
            status = response.status_code
            return response
        finally:
            route = getattr(request.scope.get("route"), "path", "unmatched")
            calls.labels(route, str(status)).inc()
            latency.labels(route).observe(perf_counter() - started)

    router = APIRouter(dependencies=[Depends(api_key_dependency(api_key))], include_in_schema=False)

    @router.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @router.get("/ready")
    async def ready() -> dict[str, str]:
        try:
            async with asyncio.timeout(3):
                async with engine.connect() as db:
                    version = (await db.execute(text("SELECT version_num FROM alembic_version"))).scalar_one()
                if version == head and (check is None or await check()):
                    return {"status": "ready"}
        except Exception as exc:
            logger.warning("Readiness probe failed: %s", type(exc).__name__)
        raise HTTPException(503, "not ready")

    @router.get("/metrics")
    async def metrics() -> Response:
        # Use a scrape-local registry so a failed probe cannot serve stale values.
        snapshot = CollectorRegistry()
        up = Gauge("payments_collection_up", "Dependency metrics available", registry=snapshot)
        try:
            async with asyncio.timeout(4):
                if collect is None:
                    await collect_storage(engine, snapshot)
                else:
                    await collect(snapshot)
            up.set(1)
        except Exception as exc:
            logger.warning("Metrics collection failed: %s", type(exc).__name__)
            up.set(0)
        return Response(generate_latest(registry) + generate_latest(snapshot), media_type=CONTENT_TYPE_LATEST)

    app.include_router(router)
    return registry
