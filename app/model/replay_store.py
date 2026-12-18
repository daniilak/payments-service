"""Schedule one explicitly selected recovery using the same lock order as the processor."""

from typing import Literal
from uuid import UUID

from sqlalchemy import DateTime, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.domain.payment import PaymentStatus
from app.domain.processing import WebhookState
from app.model.outbox import OutboxEvent
from app.model.payment import Payment
from app.model.processing import Processing
from app.model.replay import DlqReplay
from app.payment_events import PaymentCreated

Source = Literal["dlq", "outbox"]


class ReplayRefused(Exception):
    """The selected event cannot be replayed safely."""


async def schedule_replay(
    sessions: async_sessionmaker[AsyncSession],
    source: Source,
    payment_id: UUID,
    event_id: UUID,
    *,
    apply: bool,
) -> UUID | None:
    """Return the scheduled event ID, or None for a preview of a new replay."""
    async with sessions.begin() as session:
        payment = await session.get(Payment, payment_id, with_for_update=True)
        if payment is None:
            raise ReplayRefused("Unknown payment")
        receipt = await session.get(DlqReplay, event_id)
        if receipt is not None:
            # Even a crash between COMMIT and Rabbit ACK cannot reset the next generation.
            if receipt.payment_id != payment_id:
                raise ReplayRefused("Event belongs to another payment")
            return receipt.new_event_id

        state = await session.get(Processing, payment_id, with_for_update=True)
        row = await session.scalar(select(OutboxEvent).where(OutboxEvent.aggregate_id == payment_id).with_for_update())
        now = (await session.execute(select(func.clock_timestamp(type_=DateTime(timezone=True))))).scalar_one()
        if state is None:
            if payment.status != PaymentStatus.PENDING:
                raise ReplayRefused("Missing delivery history for a completed payment")
            state = Processing(payment_id=payment_id, webhook_state=WebhookState.PENDING, webhook_attempt=0)
        if state.webhook_state == WebhookState.DELIVERED or state.webhook_delivered_at is not None:
            raise ReplayRefused("Webhook already delivered")
        if state.lease_until is not None and state.lease_until > now:
            raise ReplayRefused("Processing lease is active")
        if state.current_event_id is not None and state.current_event_id != event_id:
            raise ReplayRefused("Obsolete delivery")
        if row is None:
            # Retention may have removed a published row. Require persisted evidence of its identity.
            if source != "dlq" or state.current_event_id != event_id:
                raise ReplayRefused("Cannot verify source event")
        else:
            if row.id != event_id or row.lease_token is not None:
                raise ReplayRefused("Outbox identity mismatch or publication in progress")
            expected = PaymentCreated(payment_id=payment_id, event_type="payment.created")
            if row.event_type != expected.event_type or row.payload != expected.model_dump(mode="json"):
                raise ReplayRefused("Repair the invalid outbox payload first")
            if source == "outbox":
                if row.failed_at is None or row.published_at is not None or state.webhook_attempt:
                    raise ReplayRefused("Expected an isolated, undelivered outbox event")
            # A publisher can lose every confirm even though Rabbit delivered the event.
            # In that case the stored processing identity and the DLQ delivery must agree.
            elif row.published_at is None and not (row.failed_at and state.current_event_id == event_id):
                raise ReplayRefused("Original event has no confirmed publication")

        if not apply:
            return None
        event = OutboxEvent.for_payment_created(payment_id, now)
        receipt = DlqReplay(
            source=source,
            source_event_id=event_id,
            new_event_id=event.id,
            payment_id=payment_id,
            previous_attempt=state.webhook_attempt,
            previous_state=state.webhook_state,
        )
        # Only replace the selected event. Never reset gateway outcome or payment status.
        if row is not None:
            await session.delete(row)
            await session.flush()
        state.current_event_id = event.id
        state.webhook_attempt = 0
        state.webhook_state = WebhookState.PENDING
        state.lease_id = state.lease_until = None
        session.add_all([event, receipt, state])
        return event.id
