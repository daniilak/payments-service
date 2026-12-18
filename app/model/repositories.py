import uuid

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.model.outbox import OutboxEvent
from app.model.payment import DomainError, Payment, PaymentStatus


class PaymentRepository:
    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._sessions = session_factory

    async def get_by_id(self, payment_id: uuid.UUID) -> Payment | None:
        async with self._sessions() as session:
            return await session.get(Payment, payment_id)

    async def insert_or_get(self, payment: Payment) -> Payment:
        """Persist payment and event atomically, or return the winner for this key."""
        if payment.status != PaymentStatus.PENDING:
            raise DomainError("status")
        statement = (
            insert(Payment.__table__)
            .values(
                id=payment.id,
                amount=payment.amount,
                currency=payment.currency,
                description=payment.description,
                metadata=payment.payment_metadata,
                status=payment.status,
                idempotency_key=payment.idempotency_key,
                webhook_url=payment.webhook_url,
                created_at=payment.created_at,
            )
            .on_conflict_do_nothing(constraint="uq_payments_idempotency_key")
            .returning(Payment.id)
        )
        async with self._sessions.begin() as session:
            if await session.scalar(statement) is not None:
                session.add(OutboxEvent.for_payment_created(payment.id, payment.created_at))
                return payment

            # At READ COMMITTED a separate SELECT sees the concurrent winner
            # even if it committed while our INSERT was waiting.
            query = select(Payment).where(Payment.idempotency_key == payment.idempotency_key)
            existing = (await session.scalars(query)).one()
            session.expunge(existing)
            return existing
