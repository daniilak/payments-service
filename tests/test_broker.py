import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, call
from uuid import UUID, uuid4

import pytest
from faststream.rabbit import TestRabbitBroker
from pamqp.commands import Basic

from app.failures import BusyError, PermanentError, RetryableError
from app.payment_events import PaymentCreated
from app.presenter.integrations.broker import RabbitPublisher, create_broker, declare_topology
from app.view.broker.consumer import PaymentConsumer, register_consumer


@pytest.fixture
def event():
    return PaymentCreated(payment_id=uuid4(), event_type="payment.created")


@pytest.fixture
def message():
    raw = SimpleNamespace(correlation_id=str(uuid4()))
    return SimpleNamespace(
        ack=AsyncMock(), reject=AsyncMock(), headers={}, raw_message=raw, correlation_id=raw.correlation_id
    )


async def test_faststream_subscriber_delivers_one_event_and_handles_invalid_json(settings, event):
    broker = create_broker(settings)
    processor = AsyncMock()
    event_id = uuid4()
    register_consumer(broker, processor, AsyncMock(), settings)
    assert len(broker.subscribers) == 1
    async with TestRabbitBroker(broker):
        for body in (b"{", b"\xff", event.model_dump_json().encode()):
            await broker.publish(
                body,
                exchange=settings.payments_exchange,
                routing_key=settings.payments_new_routing_key,
                content_type="application/json",
                correlation_id=str(event_id),
            )
    processor.handle.assert_awaited_once_with(event.payment_id, 1, event_id)


@pytest.mark.parametrize("raw", [None, "old-correlation-id"])
async def test_legacy_retry_does_not_inherit_a_generated_event_id(settings, event, message, raw):
    message.raw_message.correlation_id = raw
    processor, publisher = AsyncMock(), AsyncMock()
    processor.handle.side_effect = RetryableError()
    await PaymentConsumer(processor, publisher, settings).consume(event.model_dump_json().encode(), message)
    processor.handle.assert_awaited_once_with(event.payment_id, 1, None)
    publisher.schedule_retry.assert_awaited_once_with(event, 1, raw or "legacy")
    message.ack.assert_awaited_once()


@pytest.mark.parametrize("attempt", [0, -1, 4, True, 1.5, None, "", b"\xff", "1.0", "oops"])
async def test_invalid_attempt_is_dead_lettered(settings, event, message, attempt):
    processor, publisher = AsyncMock(), AsyncMock()
    message.headers[settings.attempt_header] = attempt
    await PaymentConsumer(processor, publisher, settings).consume(event.model_dump_json().encode(), message)
    message.reject.assert_awaited_once_with(requeue=False)
    message.ack.assert_not_awaited()
    processor.handle.assert_not_awaited()
    publisher.schedule_retry.assert_not_awaited()


@pytest.mark.parametrize(
    "body",
    [
        b"{",
        b"[]",
        b"{}",
        b'{"payment_id":"no","event_type":"payment.created"}',
        b'{"payment_id":"81f1baa1-1a89-4dd8-bfb3-6eff768542b5","event_type":"other"}',
    ],
)
async def test_malformed_event_is_dead_lettered(settings, message, body):
    processor, publisher = AsyncMock(), AsyncMock()
    await PaymentConsumer(processor, publisher, settings).consume(body, message)
    message.reject.assert_awaited_once_with(requeue=False)
    message.ack.assert_not_awaited()
    processor.handle.assert_not_awaited()


@pytest.mark.parametrize("error, attempt", [(PermanentError(), 1), (RetryableError(), 3), (RuntimeError(), 3)])
async def test_terminal_failure_goes_to_dlx(settings, event, message, error, attempt):
    processor, publisher = AsyncMock(), AsyncMock()
    message.headers[settings.attempt_header] = attempt
    processor.handle.side_effect = error
    await PaymentConsumer(processor, publisher, settings).consume(event.model_dump_json().encode(), message)
    processor.handle.assert_awaited_once_with(event.payment_id, attempt, UUID(message.correlation_id))
    publisher.schedule_retry.assert_not_awaited()
    message.reject.assert_awaited_once_with(requeue=False)
    message.ack.assert_not_awaited()


async def test_retry_confirmation_precedes_ack(settings, event, message):
    processor, publisher = AsyncMock(), AsyncMock()
    message.headers[settings.attempt_header] = b"2"
    processor.handle.side_effect = RetryableError()

    async def schedule(*args):
        message.ack.assert_not_awaited()

    publisher.schedule_retry.side_effect = schedule
    await PaymentConsumer(processor, publisher, settings).consume(event.model_dump_json().encode(), message)
    publisher.schedule_retry.assert_awaited_once_with(event, 2, message.correlation_id)
    message.ack.assert_awaited_once()
    message.reject.assert_not_awaited()


async def test_retry_route_failure_rejects_original_without_requeue(settings, event, message):
    processor, publisher = AsyncMock(), AsyncMock()
    processor.handle.side_effect = RuntimeError()
    publisher.schedule_retry.side_effect = TimeoutError()
    await PaymentConsumer(processor, publisher, settings).consume(event.model_dump_json().encode(), message)
    publisher.schedule_retry.assert_awaited_once_with(event, 1, message.correlation_id)
    message.reject.assert_awaited_once_with(requeue=False)
    message.ack.assert_not_awaited()


async def test_redelivery_waits_for_lease_without_spending_attempt(settings, event, message):
    processor, publisher = AsyncMock(), AsyncMock()
    processor.handle.side_effect = [BusyError(), None]
    settings = settings.model_copy(update={"nack_delay_seconds": 0.001})
    await PaymentConsumer(processor, publisher, settings).consume(event.model_dump_json().encode(), message)
    assert processor.handle.await_args_list == [call(event.payment_id, 1, UUID(message.correlation_id))] * 2
    publisher.schedule_retry.assert_not_awaited()
    message.ack.assert_awaited_once()


async def test_busy_wait_is_bounded(settings, event, message):
    processor, publisher = AsyncMock(), AsyncMock()
    processor.handle.side_effect = BusyError()
    settings = settings.model_copy(update={"processing_lease_seconds": 0.01})
    async with asyncio.timeout(1):
        await PaymentConsumer(processor, publisher, settings).consume(event.model_dump_json().encode(), message)
    publisher.schedule_retry.assert_awaited_once_with(event, 1, message.correlation_id)
    message.ack.assert_awaited_once()


async def test_shutdown_leaves_delivery_unacknowledged(settings, event, message):
    processor = AsyncMock()
    processor.handle.side_effect = asyncio.CancelledError()
    with pytest.raises(asyncio.CancelledError):
        await PaymentConsumer(processor, AsyncMock(), settings).consume(event.model_dump_json().encode(), message)
    message.reject.assert_not_awaited()
    message.ack.assert_not_awaited()


async def test_retry_routing_and_topology(settings, event):
    broker = AsyncMock()
    await declare_topology(broker, settings)
    dlq, new, *delays = [c.args[0] for c in broker.declare_queue.await_args_list]
    assert dlq.name == settings.payments_dlq
    assert new.arguments["x-dead-letter-exchange"] == settings.payments_dlx
    assert new.arguments["x-delivery-limit"] == settings.retry_limit
    assert [q.arguments["x-message-ttl"] for q in delays] == settings.retry_ttls
    publisher = RabbitPublisher(broker, settings)
    broker.publish.return_value = Basic.Ack()
    event_id = uuid4()
    await publisher.publish_created(event, event_id)
    for index in range(1, settings.retry_limit):
        await publisher.schedule_retry(event, index, str(event_id))
    for attempt, (queue, delivery) in enumerate(zip([new, *delays], broker.publish.await_args_list, strict=True), 1):
        assert delivery.kwargs["headers"] == {settings.attempt_header: attempt}
        assert delivery.kwargs["routing_key"] == queue.routing()
        assert delivery.kwargs["correlation_id"] == str(event_id)
        assert delivery.kwargs["persist"] and delivery.kwargs["mandatory"]


@pytest.mark.parametrize("confirmation", [None, Basic.Nack()])
async def test_missing_confirmation_is_not_success(settings, event, confirmation):
    broker = AsyncMock()
    broker.publish.return_value = confirmation
    with pytest.raises(RetryableError):
        await RabbitPublisher(broker, settings).publish_created(event, uuid4())
