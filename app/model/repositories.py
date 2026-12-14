import uuid

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.model.outbox import OutboxEvent
from app.model.payment import DomainError, Payment, PaymentStatus


class PaymentRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, payment_id: uuid.UUID) -> Payment | None:
        return await self._session.get(Payment, payment_id)

    async def get_for_update(self, payment_id: uuid.UUID) -> Payment | None:
        return await self._session.scalar(select(Payment).where(Payment.id == payment_id).with_for_update())

    async def get_by_idempotency_key(self, idempotency_key: str) -> Payment | None:
        return await self._session.scalar(select(Payment).where(Payment.idempotency_key == idempotency_key))

    async def insert_new(self, payment: Payment) -> OutboxEvent:
        if payment.status != PaymentStatus.PENDING:
            raise DomainError("status")
        self._session.add(payment)
        await self._session.flush()
        event = OutboxEvent.for_payment_created(payment.id, payment.created_at)
        self._session.add(event)
        return event


class OutboxRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def lock_next_unpublished(self) -> OutboxEvent | None:
        statement = (
            select(OutboxEvent)
            .where(OutboxEvent.published_at.is_(None))
            .order_by(OutboxEvent.created_at, OutboxEvent.id)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        return await self._session.scalar(statement)
