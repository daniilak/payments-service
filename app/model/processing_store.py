from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from uuid import UUID

from sqlalchemy import DateTime, func, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.domain.processing import LockedPayment
from app.domain.processing import Processing as DomainProcessing
from app.failures import PermanentError, RetryableError
from app.model.outbox import OutboxEvent
from app.model.payment import Payment
from app.model.processing import Processing


class SqlProcessingStore:
    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self._sessions = sessions

    @asynccontextmanager
    async def locked(self, payment_id: UUID, *, check_event: bool = False) -> AsyncIterator[LockedPayment]:
        try:
            async with self._sessions.begin() as session:
                # Always lock the parent first. This also serializes creation of a
                # processing row for a new payment or one predating the migration.
                payment = await session.get(Payment, payment_id, with_for_update=True)
                if payment is None:
                    raise PermanentError("payment not found")
                row = await session.get(Processing, payment_id)
                state = row.to_domain() if row else DomainProcessing(payment_id=payment_id)
                outbox_id = None
                if check_event and state.current_event_id is None:
                    outbox_id = await session.scalar(
                        select(OutboxEvent.id).where(OutboxEvent.aggregate_id == payment_id)
                    )
                # Use the database clock *after* acquiring the lock on every worker.
                clock = select(func.clock_timestamp(type_=DateTime(timezone=True)))
                now = (await session.execute(clock)).scalar_one()
                work = LockedPayment(payment.to_domain(), state, now, outbox_id)
                yield work
                if row is None:
                    if state.lease_id is None:
                        # An unrelated event must not even create a processing row.
                        return
                    row = Processing(payment_id=payment_id)
                    session.add(row)
                row.apply(state)
                payment.status = work.payment.status
                payment.processed_at = work.payment.processed_at
        except (SQLAlchemyError, OSError) as exc:
            raise RetryableError("processing database unavailable") from exc
