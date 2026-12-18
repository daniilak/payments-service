from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from uuid import UUID

from sqlalchemy import DateTime, func, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.failures import PermanentError, RetryableError
from app.model.payment import Payment
from app.model.processing import LockedPayment, Processing, WebhookState


class SqlProcessingStore:
    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self._sessions = sessions

    @asynccontextmanager
    async def locked(self, payment_id: UUID) -> AsyncIterator[LockedPayment]:
        try:
            async with self._sessions.begin() as session:
                # Always lock the parent first. This also serializes creation of a
                # processing row for a new payment or one predating the migration.
                payment = await session.get(Payment, payment_id, with_for_update=True)
                if payment is None:
                    raise PermanentError("payment not found")
                processing = await session.get(Processing, payment_id)
                if processing is None:
                    processing = Processing(
                        payment_id=payment_id,
                        webhook_attempt=0,
                        webhook_state=WebhookState.PENDING,
                    )
                    session.add(processing)
                # Use the database clock *after* acquiring the lock on every worker.
                clock = select(func.clock_timestamp(type_=DateTime(timezone=True)))
                now = (await session.execute(clock)).scalar_one()
                yield LockedPayment(payment, processing, now)
        except (SQLAlchemyError, OSError) as exc:
            raise RetryableError("processing database unavailable") from exc
