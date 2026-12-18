import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call
from uuid import uuid4

import pytest
from sqlalchemy.exc import OperationalError

from app.domain.payment import Payment, PaymentStatus
from app.domain.processing import LockedPayment, Processing
from app.failures import BusyError, PermanentError, RetryableError
from app.model.processing_store import SqlProcessingStore
from app.payment_events import PaymentCreated
from app.presenter.integrations.gateway import EmulatedGateway
from app.presenter.processing import PaymentProcessor
from app.view.broker.consumer import PaymentConsumer


class Store:
    def __init__(self):
        self.payment = Payment.create(
            amount=Decimal("123.45"),
            currency="RUB",
            description="order",
            metadata={},
            idempotency_key="order-1",
            webhook_url="https://client.example/hook",
        )
        self.state = Processing(payment_id=self.payment.id)
        self.outbox_id = None
        self.now = datetime(2026, 12, 13, 10, 15, 30, tzinfo=UTC)
        self.in_transaction = False

    @asynccontextmanager
    async def locked(self, payment_id, *, check_event=False):
        assert payment_id == self.payment.id
        assert not self.in_transaction
        self.in_transaction = True
        try:
            yield LockedPayment(self.payment, self.state, self.now, self.outbox_id if check_event else None)
        finally:
            self.in_transaction = False


@pytest.fixture
def store():
    return Store()


@pytest.fixture
def gateway():
    return Mock(wraps=EmulatedGateway(success_probability=1, min_seconds=0, max_seconds=0))


@pytest.fixture
def webhook():
    return AsyncMock()


@pytest.fixture
def processor(store, gateway, webhook):
    return PaymentProcessor(store, gateway, webhook, lease_seconds=30, retry_limit=3)


def test_gateway_stable_for_payment_id():
    key = uuid4()
    plan = EmulatedGateway(0.9, 2, 5).plan(key)
    assert EmulatedGateway(0.9, 2, 5).plan(key) == plan
    assert 2 <= plan[1].total_seconds() <= 5
    assert EmulatedGateway(0, 2, 5).plan(key)[0] == PaymentStatus.FAILED
    assert EmulatedGateway(1, 2, 5).plan(key)[0] == PaymentStatus.SUCCEEDED


async def test_gateway_decline_is_final_and_not_an_infrastructure_failure(store, gateway, webhook, processor):
    payment = store.payment
    gateway.plan.return_value = PaymentStatus.FAILED, timedelta()

    async def notify(url, payment_id, body):
        assert not store.in_transaction
        assert payment.status == PaymentStatus.FAILED
        assert url == payment.webhook_url and payment_id == payment.id
        assert body == {
            "payment_id": str(payment.id),
            "status": "failed",
            "amount": "123.45",
            "currency": "RUB",
            "processed_at": "2026-12-13T10:15:30Z",
        }

    webhook.deliver.side_effect = notify
    await processor.handle(payment.id, 1)
    await processor.handle(payment.id, 1)
    await processor.handle(payment.id, 2)
    gateway.plan.assert_called_once_with(payment.id)
    webhook.deliver.assert_awaited_once()
    assert store.state.webhook_delivered_at == store.now
    assert store.state.lease_id is store.state.lease_until is None


async def test_replay_disposition_without_duplicate_http_calls(store, gateway, webhook, processor):
    webhook.deliver.side_effect = RetryableError
    for attempt in (1, 1, 2, 2, 3):
        with pytest.raises(RetryableError):
            await processor.handle(store.payment.id, attempt)
        assert webhook.deliver.await_count == attempt
        assert store.state.webhook_state == ("retry" if attempt < 3 else "rejected")
        assert store.state.lease_id is None
    with pytest.raises(PermanentError):
        await processor.handle(store.payment.id, 3)
    await processor.handle(store.payment.id, 1)
    assert webhook.deliver.await_count == 3
    gateway.plan.assert_called_once_with(store.payment.id)
    assert store.payment.status == PaymentStatus.SUCCEEDED


async def test_lost_ack_after_confirmed_retry_can_duplicate_messages_but_not_completed_work(
    store, gateway, webhook, processor, settings
):
    event = PaymentCreated(payment_id=store.payment.id, event_type="payment.created")
    body = event.model_dump_json().encode()
    store.outbox_id = uuid4()
    webhook.deliver.side_effect = [RetryableError(), None]
    publisher = AsyncMock()
    consumer = PaymentConsumer(processor, publisher, settings)

    def delivery(attempt):
        return SimpleNamespace(
            headers={settings.attempt_header: attempt},
            raw_message=SimpleNamespace(correlation_id=str(store.outbox_id)),
            ack=AsyncMock(),
            reject=AsyncMock(),
        )

    original = delivery(1)
    original.ack.side_effect = ConnectionError()
    with pytest.raises(ConnectionError):
        await consumer.consume(body, original)
    assert store.state.webhook_state == "retry"
    # Redelivery must be safe whether the first copy of attempt 2 survived or not.
    for attempt in (1, 2, 2):
        message = delivery(attempt)
        await consumer.consume(body, message)
        message.ack.assert_awaited_once()
        message.reject.assert_not_awaited()
    assert publisher.schedule_retry.await_args_list == [call(event, 1, str(store.outbox_id))] * 2
    assert store.state.webhook_state == "delivered"
    assert store.state.webhook_attempt == 2
    assert webhook.deliver.await_count == 2
    gateway.plan.assert_called_once_with(store.payment.id)


async def test_permanent_failure_on_already_final_payment(store, gateway, webhook, processor):
    payment = store.payment
    payment.complete(PaymentStatus.SUCCEEDED, store.now)
    webhook.deliver.side_effect = PermanentError
    for attempt in (1, 1, 2):
        with pytest.raises(PermanentError):
            await processor.handle(payment.id, attempt)
    assert store.state.webhook_state == "rejected"
    assert store.state.webhook_attempt == 1
    gateway.plan.assert_not_called()
    webhook.deliver.assert_awaited_once()


async def test_delayed_retry_does_not_spend_replay_budget_or_wait_for_lease(store, gateway, webhook, processor):
    payment_id = store.payment.id
    store.payment.complete(PaymentStatus.SUCCEEDED, store.now)
    current, retired = uuid4(), uuid4()
    store.state.current_event_id = current
    token = store.state.claim(1, store.now, timedelta(seconds=30), event_id=current)
    for event_id in (None, retired):
        await processor.handle(payment_id, 3, event_id)
    assert store.state.lease_id == token
    assert store.state.webhook_attempt == 0
    store.now = store.state.lease_until
    await processor.handle(payment_id, 3, retired)
    await processor.handle(payment_id, 1, current)
    assert store.state.webhook_state == "delivered"
    assert store.state.webhook_attempt == 1
    gateway.plan.assert_not_called()
    webhook.deliver.assert_awaited_once()


async def test_legacy_message_can_retry_without_an_event_id(store, webhook, processor):
    store.outbox_id = uuid4()
    webhook.deliver.side_effect = [RetryableError(), None]
    with pytest.raises(RetryableError):
        await processor.handle(store.payment.id, 1)
    await processor.handle(store.payment.id, 2)
    assert store.state.current_event_id is None
    assert store.state.webhook_state == "delivered"
    assert webhook.deliver.await_count == 2


async def test_last_processing_attempt_is_last_even_if_webhook_has_not_run(store, webhook, processor):
    webhook.deliver.side_effect = RetryableError()
    with pytest.raises(RetryableError):
        await processor.handle(store.payment.id, 3)
    assert store.state.webhook_attempt == 3
    assert store.state.webhook_state == "rejected"
    webhook.deliver.assert_awaited_once()


async def test_worker_lost_after_http_request(store, gateway, webhook, processor):
    webhook.deliver.side_effect = [asyncio.CancelledError(), None]
    with pytest.raises(asyncio.CancelledError):
        await processor.handle(store.payment.id, 1)
    old_token = store.state.lease_id
    assert old_token is not None
    with pytest.raises(BusyError):
        await processor.handle(store.payment.id, 1)
    store.now = store.state.lease_until
    with pytest.raises(BusyError):
        store.state.require_owner(old_token, store.now)
    await processor.handle(store.payment.id, 1)
    assert store.state.webhook_state == "delivered"
    assert webhook.deliver.await_count == 2
    assert webhook.deliver.await_args_list[0] == webhook.deliver.await_args_list[1]
    gateway.plan.assert_called_once()
    with pytest.raises(BusyError):
        store.state.require_owner(old_token, store.now)


async def test_invalid_attempt_does_not_claim(store, processor):
    for attempt in (0, 4):
        with pytest.raises(PermanentError):
            await processor.handle(store.payment.id, attempt)
    assert store.state.lease_id is None


async def test_database_failure_is_retryable():
    sessions = Mock()
    sessions.begin.side_effect = OperationalError("SELECT", {}, Exception())
    with pytest.raises(RetryableError):
        async with SqlProcessingStore(sessions).locked(uuid4()):
            pytest.fail("unreachable")
