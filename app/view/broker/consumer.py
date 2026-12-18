import asyncio
import logging
from typing import Protocol
from uuid import UUID

from faststream import AckPolicy
from faststream.rabbit import RabbitBroker, RabbitMessage

from app.config import Settings
from app.failures import BusyError, PermanentError, RetryableError
from app.payment_events import PaymentCreated
from app.presenter.integrations.broker import payment_queue

logger = logging.getLogger(__name__)


class Processor(Protocol):
    async def handle(self, payment_id: UUID, attempt: int, event_id: UUID | None = None) -> None: ...


class RetryPublisher(Protocol):
    async def schedule_retry(self, event: PaymentCreated, attempt: int, correlation_id: str) -> None: ...


def read_attempt(raw: object, limit: int) -> int:
    if isinstance(raw, bytes):
        raw = raw.decode("ascii")
    if isinstance(raw, str) and raw.isascii() and raw.isdecimal():
        raw = int(raw)
    if type(raw) is not int or not 1 <= raw <= limit:
        raise ValueError("invalid attempt header")
    return raw


class PaymentConsumer:
    def __init__(self, processor: Processor, publisher: RetryPublisher, settings: Settings) -> None:
        self._processor = processor
        self._publisher = publisher
        self._settings = settings

    async def consume(self, body: bytes, message: RabbitMessage) -> None:
        try:
            event = PaymentCreated.model_validate_json(body, strict=True)
            attempt = read_attempt(message.headers.get(self._settings.attempt_header, 1), self._settings.retry_limit)
        except ValueError:
            logger.warning("Invalid payment message, sending to DLQ")
            await message.reject(requeue=False)
            return

        # FastStream synthesizes a random correlation_id for messages without one.
        # A retry must not turn such a legacy delivery into a different outbox event.
        correlation_id = message.raw_message.correlation_id or "legacy"
        try:
            event_id = UUID(correlation_id)
        except ValueError:
            event_id = None

        try:
            await self._process(event.payment_id, attempt, event_id)
        except PermanentError:
            logger.warning("Permanent payment error payment=%s attempt=%d", event.payment_id, attempt)
            await message.reject(requeue=False)
            return
        except RetryableError:
            logger.warning("Transient payment error payment=%s attempt=%d", event.payment_id, attempt)
        except Exception as exc:
            # Unknown processor failures get the same finite retry budget.
            logger.error(
                "Unexpected payment error payment=%s attempt=%d error=%s",
                event.payment_id,
                attempt,
                type(exc).__name__,
            )
        else:
            await message.ack()
            return
        if attempt >= self._settings.retry_limit:
            await message.reject(requeue=False)
            return
        try:
            await self._publisher.schedule_retry(event, attempt, correlation_id)
        except Exception as publish_error:
            # The source queue has a DLX. Keep the original body even if the retry route disappeared.
            logger.error("Retry publish failed payment=%s error=%s", event.payment_id, type(publish_error).__name__)
            await message.reject(requeue=False)
        else:
            await message.ack()

    async def _process(self, payment_id: UUID, attempt: int, event_id: UUID | None) -> None:
        # Redelivery after a crash can precede expiry of the previous worker's lease.
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._settings.processing_lease_seconds
        while True:
            try:
                await self._processor.handle(payment_id, attempt, event_id)
                return
            except BusyError as exc:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    raise RetryableError("processing lease still busy") from exc
                await asyncio.sleep(min(remaining, self._settings.nack_delay_seconds))


async def _raw_body(message: RabbitMessage) -> bytes:
    # JSON parsing must happen inside the manual-ack handler, including for malformed UTF-8.
    return message.body


def register_consumer(
    broker: RabbitBroker,
    processor: Processor,
    publisher: RetryPublisher,
    settings: Settings,
) -> None:
    consumer = PaymentConsumer(processor, publisher, settings)

    @broker.subscriber(
        payment_queue(settings),
        settings.payments_exchange,
        decoder=_raw_body,
        ack_policy=AckPolicy.MANUAL,
        no_reply=True,
    )
    async def on_payment_new(body: bytes, message: RabbitMessage) -> None:
        await consumer.consume(body, message)
