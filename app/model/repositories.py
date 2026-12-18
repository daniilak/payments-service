import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import DBAPIError, InterfaceError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeout
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.domain.payment import DomainError, Payment, PaymentStatus
from app.failures import RetryableError
from app.model.outbox import OutboxEvent
from app.model.payment import Payment as PaymentRow
from app.model.processing import Processing


class PaymentRepository:
    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._sessions = session_factory

    @asynccontextmanager
    async def _transaction(self) -> AsyncIterator[AsyncSession]:
        try:
            async with self._sessions.begin() as session:
                yield session
        except (OSError, PoolTimeout, OperationalError, InterfaceError) as exc:
            raise RetryableError("payment storage unavailable") from exc
        except DBAPIError as exc:
            # PostgreSQL lock_timeout and statement_timeout. Integrity errors must propagate.
            if exc.connection_invalidated or getattr(exc.orig, "sqlstate", None) in {"55P03", "57014"}:
                raise RetryableError("payment storage unavailable") from exc
            raise

    async def get_by_id(self, payment_id: uuid.UUID) -> Payment | None:
        async with self._transaction() as session:
            payment = await session.get(PaymentRow, payment_id)
            return payment.to_domain() if payment else None

    async def insert_or_get(self, payment: Payment) -> Payment:
        """Persist payment, event and delivery state atomically, or return the winner for this key."""
        if payment.status != PaymentStatus.PENDING:
            raise DomainError("status")
        statement = (
            insert(PaymentRow)
            .values(
                id=payment.id,
                amount=payment.amount,
                currency=payment.currency,
                description=payment.description,
                payment_metadata=payment.payment_metadata,
                status=payment.status,
                idempotency_key=payment.idempotency_key,
                webhook_url=payment.webhook_url,
                created_at=payment.created_at,
            )
            .on_conflict_do_nothing(constraint="uq_payments_idempotency_key")
            .returning(PaymentRow.id)
        )
        async with self._transaction() as session:
            if await session.scalar(statement) is not None:
                event = OutboxEvent.for_payment_created(payment.id, payment.created_at)
                session.add_all([event, Processing(payment_id=payment.id, current_event_id=event.id)])
                return payment

            # At READ COMMITTED a separate SELECT sees the concurrent winner
            # even if it committed while our INSERT was waiting.
            query = select(PaymentRow).where(PaymentRow.idempotency_key == payment.idempotency_key)
            existing = (await session.scalars(query)).one()
            return existing.to_domain()
