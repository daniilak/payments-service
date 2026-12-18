import asyncio
import logging
from collections.abc import Awaitable, Callable
from pathlib import Path
from time import perf_counter

from alembic.script import ScriptDirectory
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Counter, Gauge, Histogram, generate_latest
from sqlalchemy import and_, column, func, select, table, text
from sqlalchemy.ext.asyncio import AsyncEngine
from starlette.middleware.base import RequestResponseEndpoint

from app.model.outbox import OutboxEvent
from app.model.payment import Payment
from app.model.processing import Processing
from app.view.api.auth import api_key_dependency

logger = logging.getLogger(__name__)

WorkerCheck = Callable[[CollectorRegistry | None], Awaitable[bool]]


async def storage_ready(engine: AsyncEngine, head: str | None, *, worker: bool) -> bool:
    version = table("alembic_version", column("version_num"))
    if worker:
        writes = [
            ("payments", "UPDATE"),
            ("processing", "INSERT"),
            ("processing", "UPDATE"),
            ("outbox", "UPDATE"),
            ("outbox", "DELETE"),
        ]
    else:
        writes = [("payments", "INSERT"), ("outbox", "INSERT"), ("processing", "INSERT")]
    writable = and_(
        func.current_setting("transaction_read_only") == "off",
        *(func.has_table_privilege(name, permission) for name, permission in writes),
    )
    async with engine.connect() as db:
        current, allowed = (await db.execute(select(version.c.version_num, writable))).one()
        if current != head or not allowed:
            return False
        # Resolve all mapped columns and SELECT permissions without reading payment data.
        await db.execute(
            select(Payment, Processing, OutboxEvent)
            .join_from(Payment, Processing)
            .join_from(Payment, OutboxEvent)
            .limit(0)
        )
    return True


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
    metrics_key: str | None = None,
    check: WorkerCheck | None = None,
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

    router = APIRouter(include_in_schema=False)
    protected = [Depends(api_key_dependency(api_key))]
    metrics_auth = [Depends(api_key_dependency(api_key, additional_key=metrics_key))]

    @router.get("/health", dependencies=protected)
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    async def probe(snapshot: CollectorRegistry | None = None) -> bool:
        async with asyncio.timeout(3):
            database_ok = await storage_ready(engine, head, worker=check is not None)
            worker_ok = check is None or await check(snapshot)
            return database_ok and worker_ok

    @router.get("/ready", dependencies=protected)
    async def ready() -> dict[str, str]:
        try:
            if await probe():
                return {"status": "ready"}
        except Exception as exc:
            logger.warning("Readiness probe failed: %s", type(exc).__name__)
        raise HTTPException(503, "not ready")

    async def collect_snapshot() -> bytes:
        snapshot = CollectorRegistry()
        worker_ready = False
        try:
            async with asyncio.timeout(4):
                if check is None:
                    await collect_storage(engine, snapshot)
                else:
                    worker_ready = await probe(snapshot)
            success = True
        except Exception as exc:
            logger.warning("Metrics collection failed: %s", type(exc).__name__)
            # Never expose a partially filled snapshot, including placeholder zeros.
            snapshot = CollectorRegistry()
            success = False
        Gauge("payments_collection_up", "Dependency metrics available", registry=snapshot).set(success)
        if check is not None:
            Gauge("payments_worker_ready", "Worker readiness at scrape time", registry=snapshot).set(worker_ready)
        return generate_latest(snapshot)

    collecting: asyncio.Task[bytes] | None = None

    @router.get("/metrics", dependencies=metrics_auth)
    async def metrics() -> Response:
        nonlocal collecting
        # Concurrent scrapes share one in-flight aggregate. Never reuse a completed sample.
        if collecting is None or collecting.done():
            collecting = asyncio.create_task(collect_snapshot())
        snapshot = await asyncio.shield(collecting)
        return Response(generate_latest(registry) + snapshot, media_type=CONTENT_TYPE_LATEST)

    app.include_router(router)
    return registry
