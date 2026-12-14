import copy
import uuid
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.model.payment import Payment
from app.model.repositories import PaymentRepository
from app.presenter.errors import IdempotencyConflict, PaymentNotFound


@dataclass(frozen=True, slots=True)
class PaymentRecord:
    id: uuid.UUID
    amount: Decimal
    currency: str
    description: str
    metadata: dict[str, Any]
    status: str
    idempotency_key: str
    webhook_url: str
    created_at: datetime
    processed_at: datetime | None


def _text(value: Any) -> str:
    return value.value if hasattr(value, "value") else str(value)


def snapshot(payment: Payment) -> PaymentRecord:
    return PaymentRecord(
        id=payment.id, amount=payment.amount, currency=_text(payment.currency), description=payment.description,
        metadata=copy.deepcopy(payment.payment_metadata), status=_text(payment.status),
        idempotency_key=payment.idempotency_key, webhook_url=payment.webhook_url,
        created_at=payment.created_at, processed_at=payment.processed_at,
    )


def _same(payment: Payment, fields: dict[str, Any]) -> None:
    if not payment.same_request(
        amount=fields["amount"], currency=fields["currency"], description=fields["description"],
        metadata=fields["metadata"], webhook_url=fields["webhook_url"],
    ):
        raise IdempotencyConflict


def _idempotent(exc: IntegrityError) -> bool:
    return "idempotency" in f"{getattr(exc, 'orig', '')} {exc}".lower()


class PaymentService:
    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def create_payment(
        self, *, idempotency_key: str, amount: Decimal, currency: str, description: str,
        metadata: dict[str, Any], webhook_url: str,
    ) -> PaymentRecord:
        fields = {
            "idempotency_key": idempotency_key, "amount": amount, "currency": currency,
            "description": description, "metadata": metadata, "webhook_url": webhook_url,
        }
        try:
            return await self._write(fields)
        except IntegrityError as exc:
            if not _idempotent(exc):
                raise
        return await self._replay(fields)

    async def get_payment(self, payment_id: uuid.UUID) -> PaymentRecord:
        async with self._session_factory() as session:
            payment = await PaymentRepository(session).get_by_id(payment_id)
            if payment is None:
                raise PaymentNotFound
            return snapshot(payment)

    async def _write(self, fields: dict[str, Any]) -> PaymentRecord:
        async with self._session_factory() as session:
            async with session.begin():
                repository = PaymentRepository(session)
                existing = await repository.get_by_idempotency_key(fields["idempotency_key"])
                if existing is not None:
                    _same(existing, fields)
                    return snapshot(existing)
                payment = Payment.create(**fields)
                await repository.insert_new(payment)
                await session.flush()
                return snapshot(payment)

    async def _replay(self, fields: dict[str, Any]) -> PaymentRecord:
        async with self._session_factory() as session:
            existing = await PaymentRepository(session).get_by_idempotency_key(fields["idempotency_key"])
            if existing is None:
                raise IdempotencyConflict
            _same(existing, fields)
            return snapshot(existing)
