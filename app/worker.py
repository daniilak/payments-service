import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from time import monotonic
from uuid import UUID

from fastapi import FastAPI
from prometheus_client import CollectorRegistry, Counter, Gauge
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from app.config import Settings
from app.model.db import create_database
from app.model.outbox import OutboxEvent
from app.model.outbox_store import SqlOutboxStore
from app.monitoring import install_monitoring
from app.presenter.integrations.broker import RabbitPublisher, create_broker, declare_topology
from app.presenter.outbox_relay import OutboxRelay
from app.presenter.processing_factory import build_processor
from app.view.broker.consumer import register_consumer

logger = logging.getLogger(__name__)
BROKER_STARTUP_TIMEOUT = 30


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
    last_progress: float | None = None
    failed_event: UUID | None = None

    def on_publish(event_id: UUID, confirmed: bool) -> None:
        nonlocal failed_event, last_progress
        if confirmed:
            failed_event = None
            last_progress = monotonic()
        else:
            failed_event = event_id
            publish_errors.inc()

    relay = OutboxRelay(SqlOutboxStore(sessions), publisher, settings, on_publish=on_publish)

    async def relay_loop() -> None:
        nonlocal last_progress, failed_event
        while True:
            try:
                await relay.publish_pending()
                # A peer can confirm and prune our failed event. An idle cycle alone
                # cannot establish recovery after a missing binding.
                if failed_event is not None:
                    async with sessions() as session:
                        failed_event = await session.scalar(
                            select(OutboxEvent.id).where(
                                OutboxEvent.id == failed_event, OutboxEvent.published_at.is_(None)
                            )
                        )
                last_progress = monotonic()
                if failed_event is None:
                    heartbeat.set_to_current_time()
            except Exception as exc:
                last_progress = None
                failures.inc()
                logger.error("Outbox loop failed: %s", type(exc).__name__)
            await asyncio.sleep(settings.outbox_interval_seconds)

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        try:
            async with asyncio.timeout(BROKER_STARTUP_TIMEOUT):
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
                async with asyncio.timeout(20):
                    await broker.stop()
            finally:
                if owns_engine:
                    await engine.dispose()

    async def ready(snapshot: CollectorRegistry | None) -> bool:
        if not broker.running or not await broker.ping(timeout=1):
            raise RuntimeError("broker unavailable")
        messages = Gauge("payments_queue_ready", "Messages available for delivery", ["queue"], registry=snapshot)
        queues = [settings.payments_new_queue, settings.payments_dlq]
        queues.extend(f"{settings.retry_queue_prefix}.{index}" for index in range(1, settings.retry_limit))
        connection = await broker.connect()
        consuming = False
        # Passive inspection uses a separate channel. A missing queue closes only that channel.
        async with connection.channel() as channel:
            for exchange in (settings.payments_exchange, settings.payments_dlx):
                await channel.declare_exchange(exchange, passive=True, robust=False)
            for name in queues:
                queue = await channel.declare_queue(name, passive=True, robust=False)
                if name == settings.payments_new_queue:
                    consuming = bool(queue.declaration_result.consumer_count)
                count = queue.declaration_result.message_count
                if count is None:
                    raise RuntimeError("broker omitted queue depth")
                if snapshot is not None:
                    messages.labels(name).set(count)
                    if name == settings.payments_dlq:
                        Gauge("payments_dlq_depth", "Messages awaiting DLQ review", registry=snapshot).set(count)

        grace = settings.outbox_lease_seconds + 3 * settings.outbox_interval_seconds
        return (
            consuming
            and any(sub.running for sub in broker.subscribers)
            and failed_event is None
            and last_progress is not None
            and monotonic() - last_progress < grace
        )

    app = FastAPI(lifespan=lifespan, openapi_url=None)
    registry = install_monitoring(app, settings.api_key, engine, metrics_key=settings.metrics_key, check=ready)
    heartbeat = Gauge("payments_relay_timestamp_seconds", "Last successful relay cycle", registry=registry)
    failures = Counter("payments_relay_errors", "Failed relay cycles", registry=registry)
    publish_errors = Counter("payments_relay_publish_errors", "Failed outbox publication attempts", registry=registry)
    return app
