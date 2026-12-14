from dataclasses import dataclass
from typing import Any

from faststream.rabbit import ExchangeType, RabbitBroker, RabbitExchange, RabbitQueue

from app.config import settings


@dataclass(frozen=True, slots=True)
class FailedAttemptTarget:
    exchange: str | None
    routing_key: str
    attempt_header: int


def target_for_failed_attempt(attempt: int) -> FailedAttemptTarget:
    if attempt >= settings.retry_limit:
        return FailedAttemptTarget(settings.payments_dlx, settings.payments_dlq_routing_key, attempt)
    index = 1 if attempt < 1 else attempt
    return FailedAttemptTarget(None, f"{settings.retry_queue_prefix}.{index}", index + 1)


def _retry_queue(index: int, ttl: int) -> RabbitQueue:
    return RabbitQueue(
        f"{settings.retry_queue_prefix}.{index}",
        durable=True,
        arguments={
            "x-message-ttl": ttl,
            "x-dead-letter-exchange": settings.payments_exchange,
            "x-dead-letter-routing-key": settings.payments_new_routing_key,
        },
    )


PAYMENTS_EXCHANGE = RabbitExchange(settings.payments_exchange, type=ExchangeType.DIRECT, durable=True)
DLX_EXCHANGE = RabbitExchange(settings.payments_dlx, type=ExchangeType.DIRECT, durable=True)
NEW_QUEUE = RabbitQueue(settings.payments_new_queue, durable=True, routing_key=settings.payments_new_routing_key)
RETRY_QUEUES = [_retry_queue(index, ttl) for index, ttl in enumerate(settings.retry_ttls, start=1)]
DLQ = RabbitQueue(settings.payments_dlq, durable=True, routing_key=settings.payments_dlq_routing_key)


class RabbitPublisher:
    def __init__(self, broker: RabbitBroker) -> None:
        self._broker = broker

    async def publish_created(self, payload: dict[str, Any]) -> None:
        await self._broker.publish(
            payload, exchange=PAYMENTS_EXCHANGE, routing_key=settings.payments_new_routing_key, persist=True,
        )

    async def schedule_failed_attempt(self, payload: dict[str, Any], attempt: int) -> None:
        target = target_for_failed_attempt(attempt)
        headers = {settings.attempt_header: target.attempt_header}
        if target.exchange is None:
            await self._broker.publish(payload, queue=target.routing_key, headers=headers, persist=True)
            return
        await self._broker.publish(
            payload, exchange=DLX_EXCHANGE, routing_key=target.routing_key, headers=headers, persist=True,
        )


async def declare_topology(broker: RabbitBroker) -> None:
    await broker.declare_exchange(PAYMENTS_EXCHANGE)
    dlx = await broker.declare_exchange(DLX_EXCHANGE)
    for queue in RETRY_QUEUES:
        await broker.declare_queue(queue)
    dlq = await broker.declare_queue(DLQ)
    await dlq.bind(dlx, routing_key=settings.payments_dlq_routing_key)
