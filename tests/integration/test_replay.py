import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

import pytest
from sqlalchemy import func, select, text
from sqlalchemy.exc import IntegrityError

from app.domain.payment import Payment, PaymentStatus
from app.model.outbox import OutboxEvent
from app.model.payment import Payment as PaymentRow
from app.model.processing import Processing
from app.model.replay import DlqReplay
from app.model.replay_store import ReplayRefused, schedule_replay
from app.model.repositories import PaymentRepository
from app.payment_events import PaymentCreated
from app.presenter.integrations.broker import RabbitPublisher, create_broker, declare_topology, payment_queue
from app.replay import replay_head


async def prepare(sessions, *, published=True):
    payment = Payment.create(
        amount=Decimal("101.97"),
        currency="RUB",
        description="",
        metadata={},
        idempotency_key=str(uuid4()),
        webhook_url="https://merchant.example/notify",
    )
    await PaymentRepository(sessions).insert_or_get(payment)
    now = datetime.now(UTC)
    async with sessions.begin() as db:
        event = await db.scalar(select(OutboxEvent).where(OutboxEvent.aggregate_id == payment.id))
        if published:
            event.published_at = now
            stored = await db.get(PaymentRow, payment.id)
            stored.status, stored.processed_at = PaymentStatus.FAILED, now
            state = await db.get(Processing, payment.id)
            assert state.current_event_id == event.id
            state.webhook_attempt, state.webhook_state = 3, "rejected"
            state.gateway_ready_at, state.gateway_outcome = now, "failed"
        else:
            event.failed_at, event.attempts = now, 10
        return payment.id, event.id, now


@pytest.mark.parametrize("source", ["dlq", "outbox"])
async def test_concurrent_recovery_is_idempotent(sessions, source):
    pid, original, now = await prepare(sessions, published=source == "dlq")
    assert await schedule_replay(sessions, source, pid, original, apply=False) is None
    async with sessions() as db:
        assert await db.get(DlqReplay, original) is None
        assert await db.get(OutboxEvent, original) is not None
    results = await asyncio.gather(*(schedule_replay(sessions, source, pid, original, apply=True) for _ in range(4)))
    assert len(set(results)) == 1 and results[0] not in (None, original)
    async with sessions() as db:
        outbox = (await db.scalars(select(OutboxEvent))).one()
        receipt = (await db.scalars(select(DlqReplay))).one()
        state = await db.get(Processing, pid)
        assert receipt.source_event_id == original and receipt.source == source
        assert state.current_event_id == results[0] == outbox.id == receipt.new_event_id
        assert outbox.attempts == 0 and outbox.published_at is None and outbox.failed_at is None
        assert state.webhook_state == "pending" and state.webhook_attempt == 0
        if source == "dlq":
            payment = await db.get(PaymentRow, pid)
            assert payment.status == "failed" and payment.processed_at == now
            assert state.gateway_outcome == "failed" and state.gateway_ready_at == now
            assert receipt.previous_attempt == 3 and receipt.previous_state == "rejected"


async def test_replay_refuses_active_or_delivered_work_and_invalid_id(sessions):
    pid, original, _ = await prepare(sessions)
    with pytest.raises(ReplayRefused, match="Obsolete"):
        await schedule_replay(sessions, "dlq", pid, uuid4(), apply=True)
    async with sessions.begin() as db:
        state = await db.get(Processing, pid)
        state.lease_id, state.lease_until = uuid4(), datetime.now(UTC) + timedelta(minutes=5)
    with pytest.raises(ReplayRefused, match="active"):
        await schedule_replay(sessions, "dlq", pid, original, apply=True)
    async with sessions.begin() as db:
        state = await db.get(Processing, pid)
        state.lease_id = state.lease_until = None
        state.webhook_state, state.webhook_delivered_at = "delivered", datetime.now(UTC)
    with pytest.raises(ReplayRefused, match="already delivered"):
        await schedule_replay(sessions, "dlq", pid, original, apply=True)
    async with sessions() as db:
        assert await db.get(OutboxEvent, original)
        assert not await db.get(DlqReplay, original)


async def test_recovery_after_retention_requires_verified_identity(sessions):
    pid, original, _ = await prepare(sessions)
    async with sessions.begin() as db:
        await db.delete(await db.get(OutboxEvent, original))
    assert await schedule_replay(sessions, "dlq", pid, original, apply=True)
    pid, original, _ = await prepare(sessions)
    async with sessions.begin() as db:
        await db.delete(await db.get(OutboxEvent, original))
        (await db.get(Processing, pid)).current_event_id = None
    with pytest.raises(ReplayRefused, match="Cannot verify"):
        await schedule_replay(sessions, "dlq", pid, original, apply=True)


async def test_lost_publisher_confirms_do_not_strand_a_verified_dead_letter(sessions):
    pid, original, _ = await prepare(sessions)
    async with sessions.begin() as db:
        row = await db.get(OutboxEvent, original)
        row.published_at = None
        row.failed_at = datetime.now(UTC)
    with pytest.raises(ReplayRefused, match="isolated"):
        await schedule_replay(sessions, "outbox", pid, original, apply=True)
    assert await schedule_replay(sessions, "dlq", pid, original, apply=True)


async def test_dlq_preview_rollback_and_recovery_after_commit_before_ack(sessions, rabbit_settings):
    pid, original, _ = await prepare(sessions)
    broker = create_broker(rabbit_settings)
    try:
        await broker.connect()
        await declare_topology(broker, rabbit_settings)
        event = PaymentCreated(payment_id=pid, event_type="payment.created")
        await RabbitPublisher(broker, rabbit_settings).publish_created(event, original)
        queue = await broker.declare_queue(payment_queue(rabbit_settings))
        await (await queue.get(timeout=5)).reject(requeue=False)
        async with asyncio.timeout(10):
            while True:
                try:
                    preview = await replay_head(sessions, rabbit_settings)
                    break
                except ReplayRefused as exc:
                    if str(exc) != "DLQ is empty":
                        raise
                    await asyncio.sleep(0.1)
        assert preview == (pid, original, None)
        with pytest.raises(ReplayRefused, match="differs"):
            await replay_head(sessions, rabbit_settings, (pid, uuid4()), apply=True)
        async with sessions.begin() as db:
            await db.execute(text("ALTER TABLE dlq_replays ADD CONSTRAINT block_receipts CHECK (false)"))
        with pytest.raises(IntegrityError):
            await replay_head(sessions, rabbit_settings, (pid, original), apply=True)
        async with sessions.begin() as db:
            assert await db.get(OutboxEvent, original)
            assert (await db.get(Processing, pid)).webhook_state == "rejected"
            await db.execute(text("ALTER TABLE dlq_replays DROP CONSTRAINT block_receipts"))

        # Mimic a process that committed the replay but lost its connection before ACK.
        new_id = await schedule_replay(sessions, "dlq", pid, original, apply=True)
        assert await replay_head(sessions, rabbit_settings, (pid, original), apply=True) == (pid, original, new_id)
        with pytest.raises(ReplayRefused, match="empty"):
            await replay_head(sessions, rabbit_settings)
        async with sessions() as db:
            assert await db.scalar(select(func.count()).select_from(DlqReplay)) == 1
            assert await db.scalar(select(OutboxEvent.id)) == new_id
    finally:
        await broker.stop()
