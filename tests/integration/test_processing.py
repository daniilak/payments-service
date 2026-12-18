import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from sqlalchemy import func, select

from app.failures import BusyError, PermanentError, RetryableError
from app.model.payment import Payment, PaymentStatus
from app.model.processing import Processing
from app.model.processing_store import SqlProcessingStore
from app.presenter.integrations.gateway import EmulatedGateway
from app.presenter.integrations.webhook import WebhookClient
from app.presenter.processing import PaymentProcessor
from app.presenter.processing_factory import build_processor


async def create_payment(sessions, *, completed=False):
    payment = Payment.create(
        amount=Decimal("10.00"),
        currency="USD",
        description="",
        metadata={},
        idempotency_key=str(uuid4()),
        webhook_url="https://client.example/hook",
    )
    if completed:
        payment.complete(PaymentStatus.FAILED, datetime.now(UTC))
    async with sessions.begin() as session:
        session.add(payment)
    return payment.id


def worker(sessions, gateway, webhook):
    return PaymentProcessor(SqlProcessingStore(sessions), gateway, webhook, lease_seconds=30, retry_limit=3)


async def test_crash_during_gateway_then_competing_redeliveries(sessions):
    payment_id = await create_payment(sessions)
    started = asyncio.Event()
    webhook = AsyncMock()

    def plan(key):
        assert key == payment_id
        started.set()
        return PaymentStatus.SUCCEEDED, timedelta(seconds=20)

    gateway = Mock()
    gateway.plan.side_effect = plan
    first = asyncio.create_task(worker(sessions, gateway, webhook).handle(payment_id, 1))
    try:
        async with asyncio.timeout(10):
            await started.wait()
            # The transaction must be closed before the emulator finishes sleeping.
            with pytest.raises(BusyError):
                await worker(sessions, gateway, webhook).handle(payment_id, 1)
            async with sessions() as session:
                state = await session.get(Processing, payment_id)
                assert state.gateway_outcome == "succeeded"
                token = state.lease_id
                assert token is not None
                assert (await session.get(Payment, payment_id)).status == PaymentStatus.PENDING
    finally:
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first

    async with sessions.begin() as session:
        state = await session.get(Processing, payment_id)
        past = await session.scalar(select(func.clock_timestamp())) - timedelta(seconds=1)
        state.lease_until = state.gateway_ready_at = past

    sending = asyncio.Event()
    finish = asyncio.Event()

    async def deliver(*args):
        sending.set()
        await finish.wait()

    webhook.deliver.side_effect = deliver
    replacement = asyncio.create_task(worker(sessions, gateway, webhook).handle(payment_id, 1))
    try:
        async with asyncio.timeout(10):
            await sending.wait()
            # Neither the sleep nor the HTTP operation may hold a row lock.
            async with sessions.begin() as session:
                payment = await session.get(Payment, payment_id, with_for_update={"nowait": True})
                assert payment.status == PaymentStatus.SUCCEEDED
                state = await session.get(Processing, payment_id)
                assert state.lease_id != token
                with pytest.raises(BusyError):
                    state.require_owner(token, datetime.now(UTC))
            results = await asyncio.gather(
                *(worker(sessions, gateway, webhook).handle(payment_id, 1) for _ in range(4)),
                return_exceptions=True,
            )
            assert all(isinstance(exc, BusyError) for exc in results)
    finally:
        finish.set()
        await replacement
    await worker(sessions, gateway, webhook).handle(payment_id, 1)
    gateway.plan.assert_called_once_with(payment_id)
    webhook.deliver.assert_awaited_once()
    async with sessions() as session:
        state = await session.get(Processing, payment_id)
        assert state.webhook_state == "delivered"
        assert state.webhook_delivered_at is not None
        assert state.lease_id is state.lease_until is None


async def test_webhook_retry_without_gateway_on_old_payment(sessions):
    payment_id = await create_payment(sessions, completed=True)
    webhook = AsyncMock()
    webhook.deliver.side_effect = [RetryableError(), None]
    gateway = Mock(wraps=EmulatedGateway(1, 0, 0))
    for _ in range(2):
        with pytest.raises(RetryableError):
            await worker(sessions, gateway, webhook).handle(payment_id, 1)
    webhook.deliver.assert_awaited_once()
    await worker(sessions, gateway, webhook).handle(payment_id, 2)
    await worker(sessions, gateway, webhook).handle(payment_id, 1)
    assert webhook.deliver.await_count == 2
    assert webhook.deliver.await_args_list[0] == webhook.deliver.await_args_list[1]
    gateway.plan.assert_not_called()
    async with sessions() as session:
        state = await session.get(Processing, payment_id)
        assert state.webhook_state == "delivered" and state.webhook_attempt == 2
        assert state.gateway_outcome is None


async def test_race_on_first_processing_row(sessions, settings, monkeypatch):
    payment_id = await create_payment(sessions)
    deliver = AsyncMock()
    monkeypatch.setattr(WebhookClient, "deliver", deliver)
    results = await asyncio.gather(
        *(build_processor(sessions, settings).handle(payment_id, 1) for _ in range(6)),
        return_exceptions=True,
    )
    assert None in results
    assert all(result is None or isinstance(result, BusyError) for result in results)
    deliver.assert_awaited_once()
    with pytest.raises(PermanentError):
        await build_processor(sessions, settings).handle(uuid4(), 1)
