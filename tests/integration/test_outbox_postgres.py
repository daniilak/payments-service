import asyncio
from datetime import timedelta
from decimal import Decimal
from unittest.mock import AsyncMock
from uuid import uuid4

from sqlalchemy import func, select, update

from app.domain.payment import Payment
from app.model.outbox import OutboxEvent
from app.model.outbox_store import SqlOutboxStore
from app.model.processing import Processing
from app.model.repositories import PaymentRepository
from app.payment_events import PaymentCreated
from app.presenter.integrations.broker import RabbitPublisher, create_broker, declare_topology, payment_queue
from app.presenter.integrations.webhook import WebhookClient
from app.presenter.outbox_relay import OutboxRelay
from app.presenter.processing_factory import build_processor


async def insert_event(sessions):
    payment = Payment.create(
        amount=Decimal("1.00"),
        currency="RUB",
        description="order",
        metadata={},
        idempotency_key=uuid4().hex,
        webhook_url="https://client.example/hook",
    )
    await PaymentRepository(sessions).insert_or_get(payment)
    async with sessions() as session:
        return await session.scalar(select(OutboxEvent.id).where(OutboxEvent.aggregate_id == payment.id))


async def test_concurrent_claims_skip_locked_and_do_not_overlap(sessions):
    first, second = await insert_event(sessions), await insert_event(sessions)
    store = SqlOutboxStore(sessions)
    lease = timedelta(minutes=1)
    async with sessions.begin() as locker:
        await locker.get(OutboxEvent, first, with_for_update=True)
        async with asyncio.timeout(5):
            claimed = await store.claim(lease)
        assert claimed.id == second
    claims = await asyncio.gather(*(store.claim(lease) for _ in range(4)))
    assert [c.id for c in claims if c] == [first]


async def test_expired_lease_recovered_and_stale_owner_fenced(sessions):
    event_id = await insert_event(sessions)
    store = SqlOutboxStore(sessions)
    lease = timedelta(minutes=1)
    old = await store.claim(lease)
    assert await store.claim(lease) is None

    # Simulate elapsed database time after process loss without sleeping for a minute.
    async with sessions.begin() as session:
        await session.execute(update(OutboxEvent).where(OutboxEvent.id == event_id).values(next_attempt_at=func.now()))
    assert not await store.finish(old)
    current = await store.claim(lease)
    assert current.id == old.id == event_id and current.lease_token != old.lease_token
    assert not await store.finish(old)
    assert await store.finish(current)
    assert not await store.finish(old, error="TimeoutError")
    assert await store.claim(lease) is None
    async with sessions() as session:
        row = await session.get(OutboxEvent, event_id)
        assert row.published_at and row.attempts == 1 and row.lease_token is None


async def test_publish_holds_no_lock_and_failure_does_not_block_batch(sessions, settings):
    first, second = await insert_event(sessions), await insert_event(sessions)
    store = SqlOutboxStore(sessions)
    observed = []

    class Publisher:
        async def publish_created(self, event, event_id):
            async with sessions.begin() as observer:
                row = await observer.get(OutboxEvent, event_id, with_for_update={"nowait": True})
                assert row.lease_token and row.published_at is None
                observed.append(event_id)
            if event_id == first:
                raise TimeoutError()

    relay = OutboxRelay(store, Publisher(), settings.model_copy(update={"outbox_max_attempts": 2}))
    await relay.publish_pending()
    assert observed == [first, second]
    async with sessions.begin() as session:
        failed, ok = await session.get(OutboxEvent, first), await session.get(OutboxEvent, second)
        assert failed.attempts == 1 and failed.last_error == "TimeoutError" and failed.failed_at is None
        assert failed.next_attempt_at > failed.created_at
        assert ok.published_at and ok.attempts == 1
        failed.next_attempt_at = func.now()
    await relay.publish_pending()
    assert observed == [first, second, first]
    assert await store.claim(timedelta(seconds=30)) is None
    async with sessions() as session:
        failed = await session.get(OutboxEvent, first)
        assert failed.failed_at and failed.attempts == 2 and failed.published_at is None


async def test_cleanup_only_removes_old_publications_in_small_batches(sessions, settings):
    old = [await insert_event(sessions) for _ in range(2)]
    fresh = await insert_event(sessions)
    store = SqlOutboxStore(sessions)
    await OutboxRelay(store, AsyncMock(), settings).publish_pending()
    failed, pending = await insert_event(sessions), await insert_event(sessions)
    async with sessions.begin() as session:
        past = func.now() - timedelta(days=2)
        await session.execute(update(OutboxEvent).where(OutboxEvent.id.in_(old)).values(published_at=past))
        await session.execute(update(OutboxEvent).where(OutboxEvent.id == failed).values(failed_at=past))
    for remaining in (1, 0):
        await store.prune(timedelta(days=1), limit=1)
        async with sessions() as session:
            ids = set(await session.scalars(select(OutboxEvent.id)))
            assert len(ids.intersection(old)) == remaining
            assert ids.issuperset({fresh, failed, pending})


async def test_payment_knows_its_event_even_if_pruning_precedes_first_delivery(sessions, settings, monkeypatch):
    event_id = await insert_event(sessions)
    store = SqlOutboxStore(sessions)
    await OutboxRelay(store, AsyncMock(), settings).publish_pending()
    async with sessions.begin() as session:
        event = await session.get(OutboxEvent, event_id)
        payment_id = event.aggregate_id
        event.published_at = func.now() - timedelta(days=2)
    await store.prune(timedelta(days=1), limit=1)

    deliver = AsyncMock()
    monkeypatch.setattr(WebhookClient, "deliver", deliver)
    processor = build_processor(sessions, settings)
    await processor.handle(payment_id, 1, None)
    await processor.handle(payment_id, 3, uuid4())
    deliver.assert_not_awaited()
    async with sessions() as session:
        assert await session.get(OutboxEvent, event_id) is None
        state = await session.get(Processing, payment_id)
        assert state.current_event_id == event_id
        assert state.webhook_attempt == 0 and state.gateway_outcome is None
    await processor.handle(payment_id, 1, event_id)
    deliver.assert_awaited_once()


async def test_outbox_retries_after_rabbit_route_repair(sessions, rabbit_settings):
    event_id = await insert_event(sessions)
    broker = create_broker(rabbit_settings)
    try:
        await broker.connect()
        await declare_topology(broker, rabbit_settings)
        wrong = rabbit_settings.model_copy(update={"payments_new_routing_key": "unbound"})
        store = SqlOutboxStore(sessions)
        await OutboxRelay(store, RabbitPublisher(broker, wrong), wrong).publish_pending()
        async with sessions.begin() as session:
            row = await session.get(OutboxEvent, event_id)
            assert row.published_at is None and row.last_error and row.attempts == 1
            payment_id = row.aggregate_id
            row.next_attempt_at = func.now()

        await OutboxRelay(store, RabbitPublisher(broker, rabbit_settings), rabbit_settings).publish_pending()
        queue = await broker.declare_queue(payment_queue(rabbit_settings))
        message = await queue.get(timeout=5)
        assert message.correlation_id == str(event_id)
        assert PaymentCreated.model_validate_json(message.body).payment_id == payment_id
        await message.ack()
        async with sessions() as session:
            row = await session.get(OutboxEvent, event_id)
            assert row.published_at and row.last_error is None and row.attempts == 2
    finally:
        await broker.stop()
