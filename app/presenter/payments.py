import copy
import uuid
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any, Protocol

from app.domain.payment import Payment, PaymentCurrency, PaymentStatus
from app.presenter.errors import IdempotencyConflict, PaymentNotFound


class PaymentStore(Protocol):
    async def insert_or_get(self, payment: Payment) -> Payment:
        """Atomically create the payment with its event or return the payment for this key."""
        ...

    async def get_by_id(self, payment_id: uuid.UUID) -> Payment | None: ...


@dataclass(frozen=True, slots=True)
class PaymentRecord:
    id: uuid.UUID
    amount: Decimal
    currency: PaymentCurrency
    description: str
    metadata: dict[str, Any]
    status: PaymentStatus
    idempotency_key: str
    webhook_url: str
    created_at: datetime
    processed_at: datetime | None


def snapshot(payment: Payment) -> PaymentRecord:
    return PaymentRecord(
        id=payment.id,
        amount=payment.amount,
        currency=payment.currency,
        description=payment.description,
        metadata=copy.deepcopy(payment.payment_metadata),
        status=payment.status,
        idempotency_key=payment.idempotency_key,
        webhook_url=payment.webhook_url,
        created_at=payment.created_at,
        processed_at=payment.processed_at,
    )


class PaymentService:
    def __init__(self, store: PaymentStore) -> None:
        self._store = store

    async def create_payment(
        self,
        *,
        idempotency_key: str,
        amount: Decimal,
        currency: str,
        description: str,
        metadata: dict[str, Any],
        webhook_url: str,
    ) -> PaymentRecord:
        requested = Payment.create(
            idempotency_key=idempotency_key,
            amount=amount,
            currency=currency,
            description=description,
            metadata=metadata,
            webhook_url=webhook_url,
        )
        stored = await self._store.insert_or_get(requested)
        if stored.id != requested.id and not stored.same_request(requested):
            raise IdempotencyConflict
        return snapshot(stored)

    async def get_payment(self, payment_id: uuid.UUID) -> PaymentRecord:
        payment = await self._store.get_by_id(payment_id)
        if payment is None:
            raise PaymentNotFound
        return snapshot(payment)
