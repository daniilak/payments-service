from datetime import timedelta
from uuid import uuid4

from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.model.outbox import OutboxEvent
from app.payment_events import OutboxClaim


class SqlOutboxStore:
    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self._sessions = sessions

    async def claim(self, lease: timedelta) -> OutboxClaim | None:
        # While claimed, next_attempt_at is the lease deadline on the database clock.
        due = (
            select(OutboxEvent.id)
            .where(
                OutboxEvent.published_at.is_(None),
                OutboxEvent.failed_at.is_(None),
                OutboxEvent.next_attempt_at <= func.now(),
            )
            .order_by(OutboxEvent.next_attempt_at, OutboxEvent.created_at, OutboxEvent.id)
            .limit(1)
            .with_for_update(skip_locked=True)
            .scalar_subquery()
        )
        statement = (
            update(OutboxEvent)
            .where(OutboxEvent.id == due)
            .values(lease_token=uuid4(), next_attempt_at=func.now() + lease)
            .returning(
                OutboxEvent.id,
                OutboxEvent.aggregate_id,
                OutboxEvent.event_type,
                OutboxEvent.payload,
                OutboxEvent.lease_token,
                OutboxEvent.attempts,
            )
        )
        async with self._sessions.begin() as session:
            row = (await session.execute(statement)).mappings().one_or_none()
            return OutboxClaim(**row) if row else None

    async def finish(
        self,
        claim: OutboxClaim,
        *,
        error: str | None = None,
        retry_in: timedelta | None = None,
    ) -> bool:
        # A late worker cannot mark another worker's claim successful or failed.
        statement = (
            update(OutboxEvent)
            .where(
                OutboxEvent.id == claim.id,
                OutboxEvent.lease_token == claim.lease_token,
                OutboxEvent.next_attempt_at > func.now(),
            )
            .values(
                lease_token=None,
                attempts=OutboxEvent.attempts + 1,
                last_error=error,
                published_at=func.now() if error is None else None,
                failed_at=func.now() if error is not None and retry_in is None else None,
                next_attempt_at=func.now() + retry_in if retry_in is not None else func.now(),
            )
            .returning(OutboxEvent.id)
        )
        async with self._sessions.begin() as session:
            return await session.scalar(statement) is not None

    async def prune(self, retention: timedelta, limit: int) -> None:
        expired = (
            select(OutboxEvent.id)
            .where(OutboxEvent.published_at < func.now() - retention)
            .order_by(OutboxEvent.published_at)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        async with self._sessions.begin() as session:
            await session.execute(delete(OutboxEvent).where(OutboxEvent.id.in_(expired)))
