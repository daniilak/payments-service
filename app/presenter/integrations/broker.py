import asyncio
from uuid import UUID

from faststream.rabbit import Channel, QueueType, RabbitBroker, RabbitExchange, RabbitQueue
from pamqp.commands import Basic

from app.config import Settings
from app.failures import RetryableError
from app.payment_events import PaymentCreated


def create_broker(settings: Settings) -> RabbitBroker:
    return RabbitBroker(
        settings.rabbitmq_url,
        timeout=10,
        default_channel=Channel(prefetch_count=8, publisher_confirms=True, on_return_raises=True),
    )


def payment_queue(settings: Settings) -> RabbitQueue:
    return RabbitQueue(
        settings.payments_new_queue,
        queue_type=QueueType.QUORUM,
        routing_key=settings.payments_new_routing_key,
        arguments={
            "x-delivery-limit": settings.retry_limit,
            "x-dead-letter-exchange": settings.payments_dlx,
            "x-dead-letter-routing-key": settings.payments_dlq_routing_key,
            "x-dead-letter-strategy": "at-least-once",
            "x-overflow": "reject-publish",
        },
    )


async def declare_topology(broker: RabbitBroker, settings: Settings) -> None:
    dlx = await broker.declare_exchange(RabbitExchange(settings.payments_dlx, durable=True))
    dlq = await broker.declare_queue(RabbitQueue(settings.payments_dlq, queue_type=QueueType.QUORUM))
    await dlq.bind(dlx, routing_key=settings.payments_dlq_routing_key)

    exchange = await broker.declare_exchange(RabbitExchange(settings.payments_exchange, durable=True))
    new = await broker.declare_queue(payment_queue(settings))
    await new.bind(exchange, routing_key=settings.payments_new_routing_key)

    for index, ttl in enumerate(settings.retry_ttls, start=1):
        await broker.declare_queue(
            RabbitQueue(
                f"{settings.retry_queue_prefix}.{index}",
                queue_type=QueueType.QUORUM,
                arguments={
                    "x-message-ttl": ttl,
                    "x-dead-letter-exchange": settings.payments_exchange,
                    "x-dead-letter-routing-key": settings.payments_new_routing_key,
                    "x-dead-letter-strategy": "at-least-once",
                    "x-overflow": "reject-publish",
                },
            )
        )


class RabbitPublisher:
    def __init__(self, broker: RabbitBroker, settings: Settings) -> None:
        self._broker = broker
        self._settings = settings

    async def publish_created(self, event: PaymentCreated, event_id: UUID) -> None:
        await self._publish(
            event,
            1,
            str(event_id),
            exchange=self._settings.payments_exchange,
            routing_key=self._settings.payments_new_routing_key,
        )

    async def schedule_retry(self, event: PaymentCreated, attempt: int, correlation_id: str) -> None:
        await self._publish(
            event,
            attempt + 1,
            correlation_id,
            exchange=None,
            routing_key=f"{self._settings.retry_queue_prefix}.{attempt}",
        )

    async def _publish(
        self,
        event: PaymentCreated,
        attempt: int,
        correlation_id: str,
        *,
        exchange: str | None,
        routing_key: str,
    ) -> None:
        # Include time spent reconnecting in the deadline, before the AMQP timeout starts.
        timeout = self._settings.publish_timeout_seconds
        async with asyncio.timeout(timeout):
            confirmation = await self._broker.publish(
                event.model_dump(mode="json"),
                exchange=exchange,
                routing_key=routing_key,
                headers={self._settings.attempt_header: attempt},
                correlation_id=correlation_id,
                mandatory=True,
                persist=True,
                timeout=timeout,
            )
        if not isinstance(confirmation, Basic.Ack):
            raise RetryableError("missing positive publisher confirmation")
