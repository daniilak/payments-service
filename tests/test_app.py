import asyncio
import os
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from fastapi.testclient import TestClient
from sqlalchemy.exc import IntegrityError

from app.config import Settings, settings
from app.formatting import format_amount, format_utc
from app.model.outbox import OutboxEvent
from app.model.payment import (
    DomainError,
    Payment,
    PaymentStatus,
    StatusTransitionError,
    parse_amount,
)
from app.model.repositories import OutboxRepository, PaymentRepository
from app.presenter.errors import IdempotencyConflict, PaymentNotFound
from app.presenter.integrations.broker import RabbitPublisher, declare_topology, target_for_failed_attempt
from app.presenter.integrations.webhook import WebhookClient
from app.presenter.outbox_relay import OutboxRelay
from app.presenter.payments import PaymentService, snapshot
from app.presenter.processing import PaymentProcessor
from app.view.api.router import configure_payments, get_service
from app.view.broker import consumer


def _fields(**overrides):
    payload = {
        "amount": Decimal("10.00"),
        "currency": "RUB",
        "description": "order",
        "metadata": {"order_id": "1"},
        "idempotency_key": "key-1",
        "webhook_url": "https://client.example/hook",
    }
    payload.update(overrides)
    return payload


def _payment(**overrides):
    return Payment.create(**_fields(**overrides))


class Begin:
    async def __aenter__(self):
        return None

    async def __aexit__(self, *exc):
        return False


class Session:
    def begin(self):
        return Begin()

    async def flush(self):
        return None


class BoomSession(Session):
    async def flush(self):
        raise IntegrityError("insert", {}, Exception("uq_payments_idempotency_key"))


class OtherBoom(Session):
    async def flush(self):
        raise IntegrityError("insert", {}, Exception("other"))


class CM:
    def __init__(self, session):
        self.session = session

    async def __aenter__(self):
        return self.session

    async def __aexit__(self, *exc):
        return False


def factory(*sessions):
    items = list(sessions)

    def _factory():
        return CM(items.pop(0) if items else Session())

    return _factory


class Msg:
    def __init__(self, headers=None, raw=None):
        self.headers = headers or {}
        self.raw_message = raw
        self.acked = False
        self.nacked = False

    async def ack(self):
        self.acked = True

    async def nack(self, requeue=True):
        self.nacked = requeue


class FakeClient:
    def __init__(self, code=200, error=None):
        self.code = code
        self.error = error
        self.closed = False

    async def post(self, url, json):
        if self.error:
            raise self.error
        return SimpleNamespace(status_code=self.code)

    async def aclose(self):
        self.closed = True


def test_amount_currency_and_status_rules():
    payment = _payment()
    assert payment.status == PaymentStatus.PENDING
    assert payment.amount == Decimal("10.00")
    assert parse_amount("10") == Decimal("10.00")
    assert parse_amount(10) == Decimal("10.00")
    assert parse_amount(10.5) == Decimal("10.50")
    assert parse_amount(Decimal("10.50")) == Decimal("10.50")
    for bad in (True, None, "nope", object(), Decimal("1.234"), Decimal("0"), Decimal("-1"), Decimal("NaN")):
        with pytest.raises(DomainError):
            parse_amount(bad)
    with pytest.raises(DomainError):
        _payment(amount=settings.amount_max + 1)
    with pytest.raises(DomainError):
        _payment(currency="GBP")
    with pytest.raises(DomainError):
        _payment(description="x" * (settings.description_max_length + 1))
    with pytest.raises(DomainError):
        _payment(idempotency_key=" ")
    with pytest.raises(DomainError):
        _payment(webhook_url="ftp://client.example/hook")
    with pytest.raises(DomainError):
        _payment(metadata=["bad"])
    moment = datetime(2026, 12, 13, 10, 15, 30, tzinfo=timezone.utc)
    payment.complete(PaymentStatus.SUCCEEDED, moment)
    assert payment.processed_at == moment
    with pytest.raises(StatusTransitionError):
        payment.complete(PaymentStatus.FAILED, moment)
    fresh = _payment()
    with pytest.raises(StatusTransitionError):
        fresh.complete(PaymentStatus.PENDING, moment)
    with pytest.raises(DomainError):
        fresh.complete(PaymentStatus.FAILED, datetime(2026, 1, 1))
    fields = {k: _fields()[k] for k in ("amount", "currency", "description", "metadata", "webhook_url")}
    assert fresh.same_request(**fields)
    assert not fresh.same_request(**{**fields, "webhook_url": "https://other.example/hook"})
    canonical = _payment(metadata={"n": 1.0})
    assert canonical.payment_metadata == {"n": 1}
    assert format_amount(Decimal("10.5")) == "10.50"
    assert format_utc(moment) == "2026-12-13T10:15:30Z"
    assert format_utc(datetime(2026, 12, 13, 10, 15, 30)).endswith("Z")


def test_outbox_and_repositories():
    payment = _payment()
    event = OutboxEvent.for_payment_created(payment.id, payment.created_at)
    assert event.payload["event_type"] == settings.event_type
    event.mark_published()
    published = event.published_at
    event.mark_published(datetime(2020, 1, 1, tzinfo=timezone.utc))
    assert event.published_at == published
    session = MagicMock()
    session.flush = AsyncMock()
    stored = asyncio.run(PaymentRepository(session).insert_new(payment))
    assert stored.aggregate_id == payment.id
    assert session.add.call_count == 2
    done = _payment()
    done.complete(PaymentStatus.SUCCEEDED, datetime.now(timezone.utc))
    with pytest.raises(DomainError):
        asyncio.run(PaymentRepository(session).insert_new(done))


@pytest.mark.asyncio
async def test_repository_queries():
    session = AsyncMock()
    payment = _payment()
    session.get.return_value = payment
    session.scalar.return_value = payment
    repo = PaymentRepository(session)
    assert await repo.get_by_id(payment.id) == payment
    assert await repo.get_for_update(payment.id) == payment
    assert await repo.get_by_idempotency_key("key-1") == payment
    outbox = OutboxRepository(session)
    assert await outbox.lock_next_unpublished() == payment


def test_retry_targets_and_publisher():
    first = target_for_failed_attempt(1)
    assert first.routing_key == f"{settings.retry_queue_prefix}.1"
    assert first.attempt_header == 2
    assert target_for_failed_attempt(0).routing_key.endswith(".1")
    second = target_for_failed_attempt(2)
    assert second.routing_key.endswith(".2") and second.attempt_header == 3
    third = target_for_failed_attempt(3)
    assert third.exchange == settings.payments_dlx
    assert settings.currency_set == {"RUB", "USD", "EUR"}
    assert settings.retry_ttls == [1000, 2000]


@pytest.mark.asyncio
async def test_publisher_and_topology():
    broker = AsyncMock()
    publisher = RabbitPublisher(broker)
    await publisher.publish_created({"payment_id": "1"})
    await publisher.schedule_failed_attempt({"payment_id": "1"}, 1)
    await publisher.schedule_failed_attempt({"payment_id": "1"}, 2)
    await publisher.schedule_failed_attempt({"payment_id": "1"}, 3)
    assert broker.publish.await_count == 4
    dlx = AsyncMock()
    queues = [AsyncMock(), AsyncMock(), AsyncMock()]
    broker.declare_exchange.side_effect = [AsyncMock(), dlx]
    broker.declare_queue.side_effect = queues
    await declare_topology(broker)
    queues[-1].bind.assert_awaited()


@pytest.mark.asyncio
async def test_payment_service_paths(monkeypatch):
    payment = _payment()
    repo = SimpleNamespace(
        get_by_idempotency_key=AsyncMock(return_value=None),
        get_by_id=AsyncMock(),
        insert_new=AsyncMock(),
    )
    monkeypatch.setattr("app.presenter.payments.PaymentRepository", lambda session: repo)
    service = PaymentService(factory(Session()))
    created = await service.create_payment(**_fields())
    assert created.status == "pending"
    repo.get_by_idempotency_key.return_value = payment
    again = await service.create_payment(**_fields())
    assert again.id == payment.id
    with pytest.raises(IdempotencyConflict):
        await service.create_payment(**_fields(webhook_url="https://other.example/hook"))
    repo.get_by_idempotency_key.side_effect = [None, payment]
    raced = PaymentService(factory(BoomSession(), Session()))
    assert (await raced.create_payment(**_fields())).id == payment.id
    repo.get_by_idempotency_key.side_effect = [None, None]
    with pytest.raises(IdempotencyConflict):
        await PaymentService(factory(BoomSession(), Session())).create_payment(**_fields())
    repo.get_by_idempotency_key.side_effect = None
    repo.get_by_idempotency_key.return_value = None
    with pytest.raises(IntegrityError):
        await PaymentService(factory(OtherBoom())).create_payment(**_fields())
    repo.get_by_id.return_value = payment
    assert (await service.get_payment(payment.id)).id == payment.id
    repo.get_by_id.return_value = None
    with pytest.raises(PaymentNotFound):
        await service.get_payment(payment.id)


@pytest.mark.asyncio
async def test_processor_and_relay(monkeypatch):
    payment = _payment()
    repo = AsyncMock()
    repo.get_by_id.return_value = payment
    repo.get_for_update.return_value = payment
    monkeypatch.setattr("app.presenter.processing.PaymentRepository", lambda session: repo)
    monkeypatch.setattr("app.presenter.processing.random.random", lambda: 0.0)
    webhook = AsyncMock()
    webhook.deliver.return_value = True
    publisher = AsyncMock()
    processor = PaymentProcessor(factory(Session(), Session()), publisher, webhook)
    await processor.handle(payment.id, 1, {"payment_id": str(payment.id)})
    assert payment.status == PaymentStatus.SUCCEEDED
    webhook.deliver.return_value = False
    await processor.handle(payment.id, 2, {"payment_id": str(payment.id)})
    publisher.schedule_failed_attempt.assert_awaited()
    failed = _payment(idempotency_key="fail")
    repo.get_by_id.return_value = failed
    repo.get_for_update.return_value = failed
    monkeypatch.setattr("app.presenter.processing.random.random", lambda: 0.99)
    webhook.deliver.return_value = True
    await PaymentProcessor(factory(Session(), Session()), publisher, webhook).handle(failed.id, 1, {})
    assert failed.status == PaymentStatus.FAILED
    repo.get_by_id.return_value = None
    await processor.handle(uuid.uuid4(), 1, {})
    pending = _payment(idempotency_key="stay")
    repo.get_by_id.side_effect = [pending, pending]
    repo.get_for_update.return_value = None
    with pytest.raises(RuntimeError):
        await PaymentProcessor(factory(Session(), Session()), publisher, webhook).handle(pending.id, 1, {})
    repo.get_by_id.side_effect = [pending, None]
    await PaymentProcessor(factory(Session(), Session()), publisher, webhook).handle(pending.id, 1, {})
    final = _payment(idempotency_key="final")
    final.complete(PaymentStatus.SUCCEEDED, datetime.now(timezone.utc))
    repo.get_by_id.side_effect = None
    repo.get_by_id.return_value = final
    await PaymentProcessor(factory(Session()), publisher, webhook).handle(final.id, 1, {})
    broken = _payment(idempotency_key="broken")
    broken.status = PaymentStatus.SUCCEEDED
    broken.processed_at = None
    repo.get_by_id.return_value = broken
    with pytest.raises(RuntimeError):
        await PaymentProcessor(factory(Session()), publisher, webhook).handle(broken.id, 1, {})
    event = OutboxEvent.for_payment_created(payment.id, payment.created_at)
    outbox_repo = AsyncMock()
    outbox_repo.lock_next_unpublished.side_effect = [event, None]
    monkeypatch.setattr("app.presenter.outbox_relay.OutboxRepository", lambda session: outbox_repo)
    relay_publisher = AsyncMock()
    relay = OutboxRelay(factory(Session(), Session()), relay_publisher)
    await relay.publish_pending()
    relay_publisher.publish_created.assert_awaited()
    assert event.published_at is not None
    outbox_repo.lock_next_unpublished.side_effect = None
    outbox_repo.lock_next_unpublished.return_value = None
    await relay.publish_pending()
    outbox_repo.lock_next_unpublished.return_value = event
    relay_publisher.publish_created.side_effect = RuntimeError("down")
    await relay.publish_pending()


@pytest.mark.asyncio
async def test_webhook_client(monkeypatch):
    client = WebhookClient()
    client._client = FakeClient(204)
    assert await client.deliver("https://client.example/hook", {"ok": True})
    client._client = FakeClient(500)
    assert not await client.deliver("https://client.example/hook", {"ok": True})
    client._client = FakeClient(error=httpx.ConnectError("down"))
    assert not await client.deliver("https://client.example/hook", {"ok": True})
    owned = FakeClient(200)
    monkeypatch.setattr("app.presenter.integrations.webhook.httpx.AsyncClient", lambda **kwargs: owned)
    fresh = WebhookClient()
    assert await fresh.deliver("https://client.example/hook", {"ok": True})
    assert owned.closed
    real = WebhookClient()
    await real.start()
    await real.start()
    await real.stop()
    await real.stop()


def test_http_api():
    from app.main import app

    payment = _payment()
    record = snapshot(payment)

    class Service:
        async def create_payment(self, **kwargs):
            self.kwargs = kwargs
            if kwargs["idempotency_key"] == "conflict":
                raise IdempotencyConflict
            return record

        async def get_payment(self, payment_id):
            if payment_id != payment.id:
                raise PaymentNotFound
            return record

    configure_payments(Service())
    client = TestClient(app)
    body = {"amount": "10.00", "currency": "RUB", "webhook_url": "https://client.example/hook"}
    assert client.get("/health").status_code == 200
    assert client.post("/api/v1/payments", json=body).status_code == 401
    headers = {"X-API-Key": settings.api_key, "Idempotency-Key": "order-1"}
    created = client.post("/api/v1/payments", json=body, headers=headers)
    assert created.status_code == 202
    assert created.json()["payment_id"] == str(payment.id)
    assert created.json()["created_at"].endswith("Z")
    conflict = client.post("/api/v1/payments", json=body, headers={**headers, "Idempotency-Key": "conflict"})
    assert conflict.status_code == 409
    assert client.post("/api/v1/payments", json={**body, "amount": "1.234"}, headers=headers).status_code == 422
    assert client.post("/api/v1/payments", json={**body, "currency": "GBP"}, headers=headers).status_code == 422
    assert client.post("/api/v1/payments", json={**body, "webhook_url": "/rel"}, headers=headers).status_code == 422
    assert client.post(
        "/api/v1/payments", json=body, headers={"X-API-Key": settings.api_key, "Idempotency-Key": " "}
    ).status_code == 422
    assert client.post("/api/v1/payments", json=body, headers={"X-API-Key": "nope"}).status_code == 401
    assert client.get(f"/api/v1/payments/{payment.id}", headers={"X-API-Key": settings.api_key}).status_code == 200
    missing = client.get(f"/api/v1/payments/{uuid.uuid4()}", headers={"X-API-Key": settings.api_key})
    assert missing.status_code == 404
    assert client.get("/api/v1/payments/not-a-uuid", headers={"X-API-Key": settings.api_key}).status_code == 422
    saved = get_service()
    import app.view.api.router as router_module
    router_module._service = None
    with pytest.raises(RuntimeError):
        get_service()
    router_module._service = saved


def test_empty_api_key(monkeypatch):
    monkeypatch.setenv("API_KEY", " ")
    with pytest.raises(ValueError):
        Settings()


@pytest.mark.asyncio
async def test_consumer_and_entrypoint(monkeypatch):
    message = Msg()
    monkeypatch.setattr(consumer.processor, "handle", AsyncMock())
    await consumer.on_payment_new({"payment_id": str(uuid.uuid4()), "event_type": settings.event_type}, message)
    assert message.acked
    bad = Msg()
    await consumer.on_payment_new({"nope": 1}, bad)
    assert bad.acked
    foreign = Msg()
    await consumer.on_payment_new(["bad"], foreign)
    assert foreign.acked
    failed = Msg(headers={settings.attempt_header: b"2"})
    consumer.processor.handle.side_effect = RuntimeError("boom")
    await consumer.on_payment_new({"payment_id": str(uuid.uuid4())}, failed)
    assert failed.nacked
    raw = Msg(raw=SimpleNamespace(headers={settings.attempt_header: "4"}))
    assert consumer.read_attempt(raw) == 4
    assert consumer.read_attempt(Msg(headers={settings.attempt_header: "0"})) == 1
    assert consumer.read_attempt(Msg(headers={settings.attempt_header: "no"})) == 1
    assert consumer.read_attempt(Msg(headers={settings.attempt_header.encode(): b"3"})) == 3
    monkeypatch.setattr(consumer.broker, "connect", AsyncMock())
    monkeypatch.setattr(consumer, "declare_topology", AsyncMock())
    monkeypatch.setattr(consumer.relay, "publish_pending", AsyncMock(side_effect=RuntimeError("db")))
    await consumer.on_startup()
    await consumer.after_startup()
    await consumer.on_shutdown()

    async def cancelled():
        raise asyncio.CancelledError

    monkeypatch.setattr(consumer.relay, "publish_pending", cancelled)
    with pytest.raises(asyncio.CancelledError):
        await consumer._relay_loop()

    import app.entrypoint as entrypoint
    monkeypatch.setattr(entrypoint.subprocess, "check_call", lambda *args, **kwargs: None)
    monkeypatch.setattr(entrypoint.os, "execvp", lambda *args, **kwargs: (_ for _ in ()).throw(SystemExit(0)))
    monkeypatch.setattr(entrypoint.sys, "argv", ["entrypoint", "api"])
    with pytest.raises(SystemExit):
        entrypoint.main()
    monkeypatch.setattr(entrypoint.sys, "argv", ["entrypoint", "consumer"])
    with pytest.raises(SystemExit):
        entrypoint.main()
    monkeypatch.setattr(entrypoint.sys, "argv", ["entrypoint", "nope"])
    with pytest.raises(SystemExit):
        entrypoint.main()
    assert os.environ["API_KEY"]
