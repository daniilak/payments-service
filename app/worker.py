import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from time import monotonic

from fastapi import FastAPI
from prometheus_client import CollectorRegistry, Counter, Gauge
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from app.config import Settings
from app.model.db import create_database
from app.model.outbox_store import SqlOutboxStore
from app.monitoring import install_monitoring
from app.presenter.integrations.broker import RabbitPublisher, create_broker, declare_topology
from app.presenter.outbox_relay import OutboxRelay
from app.presenter.processing_factory import build_processor
from app.view.broker.consumer import register_consumer

logger = logging.getLogger(__name__)


def create_worker(settings: Settings, *, engine: AsyncEngine | None = None) -> FastAPI:
    owns_engine = engine is None
    if engine is None:
        engine, sessions = create_database(settings.database_url)
    else:
        sessions = async_sessionmaker(engine, expire_on_commit=False)

    broker = create_broker(settings)
    publisher = RabbitPublisher(broker, settings)
    processor = build_processor(sessions, settings)
    register_consumer(broker, processor, publisher, settings)
    relay = OutboxRelay(SqlOutboxStore(sessions), publisher, settings)
    last_success: float | None = None

    async def relay_loop() -> None:
        nonlocal last_success
        while True:
            try:
                await relay.publish_pending()
                last_success = monotonic()
                heartbeat.set_to_current_time()
            except Exception as exc:
                failures.inc()
                logger.error("Outbox loop failed: %s", type(exc).__name__)
            await asyncio.sleep(settings.outbox_interval_seconds)

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        try:
            await broker.connect()
            await declare_topology(broker, settings)
            await broker.start()
            task = asyncio.create_task(relay_loop(), name="outbox")
            try:
                yield
            finally:
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
        finally:
            try:
                await broker.stop()
            finally:
                if owns_engine:
                    await engine.dispose()

    async def ready() -> bool:
        if last_success is None or not await broker.ping(timeout=1):
            return False
        grace = settings.outbox_batch_limit * settings.publish_timeout_seconds + 3 * settings.outbox_interval_seconds
        return monotonic() - last_success < grace

    async def collect(registry: CollectorRegistry) -> None:
        messages = Gauge("payments_queue_ready", "Messages available for delivery", ["queue"], registry=registry)
        queues = [settings.payments_new_queue, settings.payments_dlq]
        queues.extend(f"{settings.retry_queue_prefix}.{index}" for index in range(1, settings.retry_limit))
        connection = await broker.connect()
        # Passive inspection uses a separate channel. A missing queue closes only that channel.
        async with connection.channel() as channel:
            for name in queues:
                queue = await channel.declare_queue(name, passive=True, robust=False)
                count = queue.declaration_result.message_count
                if count is None:
                    raise RuntimeError("broker omitted queue depth")
                messages.labels(name).set(count)

    app = FastAPI(lifespan=lifespan, openapi_url=None)
    registry = install_monitoring(app, settings.api_key, engine, check=ready, collect=collect)
    heartbeat = Gauge("payments_relay_timestamp_seconds", "Last successful relay cycle", registry=registry)
    failures = Counter("payments_relay_errors", "Failed relay cycles", registry=registry)
    return app
