import enum
import uuid
from copy import deepcopy
from dataclasses import asdict
from datetime import datetime
from decimal import Decimal
from typing import Any, Self

from sqlalchemy import CheckConstraint, DateTime, Enum, Numeric, String, Text, UniqueConstraint, Uuid, func, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.domain.payment import (
    IDEMPOTENCY_KEY_MAX_LENGTH,
    DomainError,
    PaymentCurrency,
    PaymentStatus,
    StatusTransitionError,
    normalize_amount,
    parse_amount,
)
from app.domain.payment import Payment as DomainPayment
from app.model.base import Base

# Preserve the original import paths for callers updating to the domain model.
__all__ = [
    "DomainError",
    "Payment",
    "PaymentCurrency",
    "PaymentStatus",
    "StatusTransitionError",
    "normalize_amount",
    "parse_amount",
]


def _pg_enum(enum_cls: type[enum.Enum], name: str) -> Enum:
    return Enum(enum_cls, name=name, values_callable=lambda obj: [item.value for item in obj], native_enum=True)


class Payment(Base):
    __tablename__ = "payments"
    __table_args__ = (
        UniqueConstraint("idempotency_key", name="uq_payments_idempotency_key"),
        CheckConstraint("amount > 0 AND amount <> 'NaN'::numeric", name="amount_positive"),
        CheckConstraint(
            "(status = 'pending' AND processed_at IS NULL) OR "
            "(status IN ('succeeded', 'failed') AND processed_at IS NOT NULL)",
            name="status_processed_at",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    amount: Mapped[Decimal] = mapped_column(Numeric(18, 2), nullable=False)
    currency: Mapped[PaymentCurrency] = mapped_column(_pg_enum(PaymentCurrency, "payment_currency"), nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False, server_default=text("''"))
    payment_metadata: Mapped[dict[str, Any]] = mapped_column(
        "metadata",
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    )
    status: Mapped[PaymentStatus] = mapped_column(
        _pg_enum(PaymentStatus, "payment_status"),
        nullable=False,
        server_default=text("'pending'::payment_status"),
    )
    idempotency_key: Mapped[str] = mapped_column(String(IDEMPOTENCY_KEY_MAX_LENGTH), nullable=False)
    webhook_url: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    def to_domain(self) -> DomainPayment:
        return DomainPayment(
            id=self.id,
            amount=self.amount,
            currency=self.currency,
            description=self.description,
            payment_metadata=deepcopy(self.payment_metadata),
            status=self.status,
            idempotency_key=self.idempotency_key,
            webhook_url=self.webhook_url,
            created_at=self.created_at,
            processed_at=self.processed_at,
        )

    @classmethod
    def from_domain(cls, payment: DomainPayment) -> Self:
        return cls(**asdict(payment))

    @classmethod
    def create(
        cls,
        *,
        amount: Decimal,
        currency: str,
        description: str,
        metadata: dict[str, Any],
        idempotency_key: str,
        webhook_url: str,
        now: datetime | None = None,
    ) -> Self:
        return cls.from_domain(
            DomainPayment.create(
                amount=amount,
                currency=currency,
                description=description,
                metadata=metadata,
                idempotency_key=idempotency_key,
                webhook_url=webhook_url,
                now=now,
            )
        )

    def same_request(self, other: "Payment") -> bool:
        return self.to_domain().same_request(other.to_domain())

    def complete(self, status: PaymentStatus, processed_at: datetime) -> None:
        payment = self.to_domain()
        payment.complete(status, processed_at)
        self.status = payment.status
        self.processed_at = payment.processed_at
