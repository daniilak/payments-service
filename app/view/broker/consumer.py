import asyncio
import contextlib
import logging
from typing import Any
from uuid import UUID

from faststream import AckPolicy, FastStream
from faststream.rabbit import RabbitBroker, RabbitMessage

from app.config import settings
from app.model.db import session_factory
from app.presenter.integrations.broker import (
    NEW_QUEUE, PAYMENTS_EXCHANGE, RabbitPublisher, declare_topology,
)
from app.presenter.integrations.webhook import WebhookClient
from app.presenter.outbox_relay import OutboxRelay
from app.presenter.processing import PaymentProcessor

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
logger = logging.getLogger(__name__)
broker = RabbitBroker(settings.rabbitmq_url)
app = FastStream(broker)
publisher = RabbitPublisher(broker)
webhook = WebhookClient()
processor = PaymentProcessor(session_factory, publisher, webhook)
relay = OutboxRelay(session_factory, publisher)
_relay_task: asyncio.Task[None] | None = None


def _header(headers: Any, name: str) -> Any:
    if not headers:
        return None
    if name in headers:
        return headers[name]
    encoded = name.encode()
    return headers[encoded] if encoded in headers else None


def read_attempt(message: RabbitMessage) -> int:
    raw = _header(message.headers, settings.attempt_header)
    if raw is None:
        raw = _header(getattr(message.raw_message, "headers", None), settings.attempt_header)
    if isinstance(raw, bytes):
        raw = raw.decode()
    try:
        attempt = int(raw) if raw is not None else 1
    except (TypeError, ValueError):
        return 1
    return attempt if attempt >= 1 else 1


async def _relay_loop() -> None:
    while True:
        try:
            await relay.publish_pending()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("outbox loop failed")
        await asyncio.sleep(settings.outbox_interval_seconds)


@app.on_startup
async def on_startup() -> None:
    await webhook.start()
    await broker.connect()
    await declare_topology(broker)


@app.after_startup
async def after_startup() -> None:
    global _relay_task
    await declare_topology(broker)
    _relay_task = asyncio.create_task(_relay_loop())


@app.on_shutdown
async def on_shutdown() -> None:
    if _relay_task is not None:
        _relay_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await _relay_task
    await webhook.stop()


@broker.subscriber(NEW_QUEUE, PAYMENTS_EXCHANGE, ack_policy=AckPolicy.MANUAL)
async def on_payment_new(body: dict[str, Any], message: RabbitMessage) -> None:
    if not isinstance(body, dict):
        await message.ack()
        return
    try:
        payment_id = UUID(str(body["payment_id"]))
    except (KeyError, TypeError, ValueError):
        logger.error("invalid payment message")
        await message.ack()
        return
    event_type = body.get("event_type") or settings.event_type
    if not isinstance(event_type, str):
        event_type = settings.event_type
    try:
        await processor.handle(payment_id, read_attempt(message), {"payment_id": str(payment_id), "event_type": event_type})
    except Exception:
        logger.exception("payment %s failed", payment_id)
        await asyncio.sleep(settings.nack_delay_seconds)
        await message.nack(requeue=True)
        return
    await message.ack()


if __name__ == "__main__":
    asyncio.run(app.run())
