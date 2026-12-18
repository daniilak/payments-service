import asyncio
from decimal import Decimal
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import func, select, text
from sqlalchemy.exc import IntegrityError

from app.main import create_app
from app.model.outbox import OutboxEvent
from app.model.payment import Payment
from app.model.processing import Processing
from app.model.repositories import PaymentRepository
from app.presenter.payments import PaymentService

PAYMENT = {
    "amount": "9999999999999999.99",
    "currency": "EUR",
    "description": "Заказ 12",
    "metadata": {"items": [True, 2, "три"], "discount": 0.25},
    "webhook_url": "https://client.example/hook",
}


async def test_racing_http_requests_write_one_payment_and_event(sessions, settings, empty_database):
    app = create_app(settings, engine=empty_database)
    path = f"{settings.api_prefix}/payments"
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app),
        base_url="http://test",
        headers={"X-API-Key": settings.api_key, "Idempotency-Key": "order-12"},
    ) as client:
        # Submit two competing payloads, with four exact retries of each.
        other = {**PAYMENT, "amount": "9999999999999999.98"}
        requests = [PAYMENT, other] * 5
        responses = await asyncio.gather(*(client.post(path, json=body) for body in requests))
        accepted = [r.json() for r in responses if r.status_code == 202]
        assert len(accepted) == 5
        assert all(result == accepted[0] for result in accepted)
        payment_id = accepted[0]["payment_id"]
        details = await client.get(f"{path}/{payment_id}")
        assert details.status_code == 200
        saved = details.json()
        assert saved["metadata"] == PAYMENT["metadata"]
        for request, response in zip(requests, responses, strict=True):
            assert response.status_code == (202 if request["amount"] == saved["amount"] else 409)

    async with sessions() as session:
        payment = (await session.scalars(select(Payment))).one()
        event = (await session.scalars(select(OutboxEvent))).one()
        state = (await session.scalars(select(Processing))).one()
        assert str(payment.id) == payment_id
        assert event.aggregate_id == payment.id
        assert state.payment_id == payment.id and state.current_event_id == event.id
        assert state.webhook_attempt == 0 and state.webhook_state == "pending"
        assert event.created_at == payment.created_at
        assert event.payload == {"event_type": "payment.created", "payment_id": payment_id}


async def test_outbox_integrity_failure_rolls_back_payment_and_propagates(sessions):
    # A failure on the second write must never be mistaken for a key conflict.
    async with sessions.begin() as session:
        await session.execute(text("ALTER TABLE outbox ADD CONSTRAINT test_idempotency_error CHECK (false)"))

    service = PaymentService(PaymentRepository(sessions))
    with pytest.raises(IntegrityError):
        await service.create_payment(
            **{**PAYMENT, "amount": Decimal(PAYMENT["amount"])},
            idempotency_key="must-rollback",
        )

    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(Payment)) == 0
        assert await session.scalar(select(func.count()).select_from(OutboxEvent)) == 0
        assert await session.scalar(select(func.count()).select_from(Processing)) == 0


async def test_database_rejects_nan_even_if_client_bypasses_api(sessions):
    with pytest.raises(IntegrityError, match="ck_payments_amount_positive"):
        async with sessions.begin() as session:
            await session.execute(
                text("""
                    INSERT INTO payments (id, amount, currency, idempotency_key, webhook_url)
                    VALUES (:id, 'NaN', 'EUR', 'invalid-amount', 'https://merchant.example/hook')
                """),
                {"id": uuid4()},
            )


async def test_locked_payment_table_returns_retryable_api_error(sessions, settings, empty_database):
    app = create_app(settings, engine=empty_database)
    path = f"{settings.api_prefix}/payments"
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app),
        base_url="http://test",
        headers={"X-API-Key": settings.api_key, "Idempotency-Key": "lock-timeout"},
    ) as client:
        async with asyncio.timeout(5), empty_database.begin() as holder:
            await holder.execute(text("LOCK TABLE payments IN ACCESS EXCLUSIVE MODE"))
            # Set a short deadline on the API connection, independent of the lock holder.
            async with empty_database.begin() as api:
                await api.execute(text("SET lock_timeout = '100ms'"))
            for response in (await client.post(path, json=PAYMENT), await client.get(f"{path}/{uuid4()}")):
                assert response.status_code == 503
                assert response.json() == {"detail": "Сервис временно недоступен"}
        assert (await client.post(path, json=PAYMENT)).status_code == 202
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(Payment)) == 1
        assert await session.scalar(select(func.count()).select_from(OutboxEvent)) == 1
