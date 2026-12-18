import asyncio
import time
from unittest.mock import AsyncMock
from uuid import uuid4

import aio_pika
import pytest
from aio_pika.exceptions import DeliveryError
from faststream.rabbit import QueueType, RabbitQueue

from app.failures import BusyError, RetryableError
from app.payment_events import PaymentCreated
from app.presenter.integrations.broker import RabbitPublisher, create_broker, declare_topology
from app.view.broker.consumer import register_consumer


@pytest.fixture
async def broker(rabbit_settings):
    instance = create_broker(rabbit_settings)
    try:
        await instance.connect()
        await declare_topology(instance, rabbit_settings)
        yield instance
    finally:
        await instance.stop()


@pytest.fixture
def event():
    return PaymentCreated(payment_id=uuid4(), event_type="payment.created")


async def dead_letter(broker, settings):
    queue = await broker.declare_queue(RabbitQueue(settings.payments_dlq, queue_type=QueueType.QUORUM))
    async with asyncio.timeout(10):
        while (message := await queue.get(fail=False)) is None:
            await asyncio.sleep(0.02)
        await message.ack()
        return message


async def test_retry_delays_then_dlq(broker, rabbit_settings, event):
    publisher = RabbitPublisher(broker, rabbit_settings)
    attempts = []

    class Processor:
        async def handle(self, payment_id, attempt, event_id):
            attempts.append((payment_id, attempt, time.monotonic(), event_id))
            raise RetryableError()

    register_consumer(broker, Processor(), publisher, rabbit_settings)
    await broker.start()
    event_id = uuid4()
    await publisher.publish_created(event, event_id)
    failed = await dead_letter(broker, rabbit_settings)
    assert [(pid, attempt, eid) for pid, attempt, _, eid in attempts] == [
        (event.payment_id, i, event_id) for i in (1, 2, 3)
    ]
    for first, second, ttl in zip(attempts[:-1], attempts[1:], rabbit_settings.retry_ttls, strict=True):
        assert second[2] - first[2] >= ttl / 1000 - 0.015
    assert failed.correlation_id == str(event_id)
    assert failed.headers[rabbit_settings.attempt_header] == 3
    assert PaymentCreated.model_validate_json(failed.body) == event


async def test_broken_json_preserved_in_dlq(broker, rabbit_settings):
    processor = AsyncMock()
    register_consumer(broker, processor, RabbitPublisher(broker, rabbit_settings), rabbit_settings)
    await broker.start()
    original = b'{"payment_id":"\xff'
    await broker.publish(
        original,
        exchange=rabbit_settings.payments_exchange,
        routing_key=rabbit_settings.payments_new_routing_key,
        content_type="application/json",
        persist=True,
    )
    assert (await dead_letter(broker, rabbit_settings)).body == original
    processor.handle.assert_not_awaited()


async def test_missing_retry_route_dead_letters_original(broker, rabbit_settings, event):
    processor = AsyncMock()
    processor.handle.side_effect = RetryableError()
    missing = rabbit_settings.model_copy(update={"retry_queue_prefix": f"missing.{uuid4().hex}"})
    register_consumer(broker, processor, RabbitPublisher(broker, missing), rabbit_settings)
    await broker.start()
    event_id = uuid4()
    await RabbitPublisher(broker, rabbit_settings).publish_created(event, event_id)
    failed = await dead_letter(broker, rabbit_settings)
    assert failed.headers[rabbit_settings.attempt_header] == 1
    assert PaymentCreated.model_validate_json(failed.body) == event
    processor.handle.assert_awaited_once_with(event.payment_id, 1, event_id)


async def test_unroutable_publish_raises_despite_confirm(broker, rabbit_settings, event):
    missing = rabbit_settings.model_copy(update={"payments_new_routing_key": f"missing.{uuid4().hex}"})
    with pytest.raises(DeliveryError):
        await RabbitPublisher(broker, missing).publish_created(event, uuid4())


async def test_disconnected_worker_redelivers_without_consuming_an_attempt(broker, rabbit_settings, event):
    publisher = RabbitPublisher(broker, rabbit_settings)
    event_id = uuid4()
    await publisher.publish_created(event, event_id)
    # Drop a different connection with an unacknowledged delivery, as on worker failure.
    async with await aio_pika.connect(rabbit_settings.rabbitmq_url, timeout=5) as client:
        channel = await client.channel()
        queue = await channel.get_queue(rabbit_settings.payments_new_queue, ensure=False)
        original = await queue.get(no_ack=False)
        assert PaymentCreated.model_validate_json(original.body) == event

    processed = asyncio.Event()
    attempts = []

    class Processor:
        async def handle(self, payment_id, attempt, event_id):
            attempts.append((payment_id, attempt, event_id))
            if len(attempts) == 1:
                raise BusyError()
            processed.set()

    settings = rabbit_settings.model_copy(update={"nack_delay_seconds": 0.01})
    register_consumer(broker, Processor(), publisher, settings)
    await broker.start()
    await asyncio.wait_for(processed.wait(), timeout=5)
    assert attempts == [(event.payment_id, 1, event_id)] * 2
