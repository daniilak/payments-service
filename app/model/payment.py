import enum
import json
import uuid
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any
from urllib.parse import urlsplit

from sqlalchemy import CheckConstraint, DateTime, Enum, Numeric, String, Text, UniqueConstraint, Uuid, func
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.config import settings
from app.model.base import Base


class DomainError(Exception):
    pass


class StatusTransitionError(DomainError):
    pass


class PaymentCurrency(enum.StrEnum):
    RUB = "RUB"
    USD = "USD"
    EUR = "EUR"


class PaymentStatus(enum.StrEnum):
    PENDING = "pending"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


def _pg_enum(enum_cls: type[enum.Enum], name: str) -> Enum:
    return Enum(enum_cls, name=name, values_callable=lambda obj: [item.value for item in obj], native_enum=True)


def canonicalize_metadata(value: dict[str, Any]) -> dict[str, Any]:
    try:
        loaded = json.loads(json.dumps(value, sort_keys=True, separators=(",", ":")))
    except (TypeError, ValueError) as exc:
        raise DomainError("metadata") from exc
    if not isinstance(loaded, dict):
        raise DomainError("metadata")
    return loaded


def _places(amount: Decimal) -> int:
    exponent = amount.as_tuple().exponent
    if not isinstance(exponent, int):
        raise DomainError("amount")
    return 0 if exponent >= 0 else -exponent


def normalize_amount(amount: Decimal) -> Decimal:
    if not isinstance(amount, Decimal) or not amount.is_finite() or _places(amount) > settings.amount_scale:
        raise DomainError("amount")
    quantized = amount.quantize(Decimal(1).scaleb(-settings.amount_scale))
    if quantized <= 0 or quantized > settings.amount_max:
        raise DomainError("amount")
    return quantized


def parse_amount(value: Any) -> Decimal:
    if isinstance(value, bool) or value is None:
        raise DomainError("amount")
    try:
        if isinstance(value, float):
            amount = Decimal(str(value))
        elif isinstance(value, int):
            amount = Decimal(value)
        elif isinstance(value, str):
            amount = Decimal(value.strip())
        elif isinstance(value, Decimal):
            amount = value
        else:
            raise DomainError("amount")
    except (InvalidOperation, ValueError) as exc:
        raise DomainError("amount") from exc
    return normalize_amount(amount)


def ensure_currency(value: str) -> PaymentCurrency:
    if value not in settings.currency_set:
        raise DomainError("currency")
    try:
        return PaymentCurrency(value)
    except ValueError as exc:
        raise DomainError("currency") from exc


def validate_webhook(url: str) -> str:
    parsed = urlsplit(url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise DomainError("webhook_url")
    return url


def validate_key(value: str) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > settings.idempotency_key_max_length:
        raise DomainError("idempotency_key")
    return value


def validate_description(value: str) -> str:
    if not isinstance(value, str) or len(value) > settings.description_max_length:
        raise DomainError("description")
    return value


class Payment(Base):
    __tablename__ = "payments"
    __table_args__ = (
        UniqueConstraint("idempotency_key", name="uq_payments_idempotency_key"),
        CheckConstraint("amount > 0", name="ck_payments_amount_positive"),
        CheckConstraint(
            "(status = 'pending' AND processed_at IS NULL) OR "
            "(status IN ('succeeded', 'failed') AND processed_at IS NOT NULL)",
            name="ck_payments_status_processed_at",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    amount: Mapped[Decimal] = mapped_column(Numeric(settings.amount_precision, settings.amount_scale), nullable=False)
    currency: Mapped[PaymentCurrency] = mapped_column(_pg_enum(PaymentCurrency, "payment_currency"), nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False, default="")
    payment_metadata: Mapped[dict[str, Any]] = mapped_column("metadata", JSONB, nullable=False, default=dict)
    status: Mapped[PaymentStatus] = mapped_column(
        _pg_enum(PaymentStatus, "payment_status"), nullable=False, default=PaymentStatus.PENDING,
    )
    idempotency_key: Mapped[str] = mapped_column(String(settings.idempotency_key_max_length), nullable=False)
    webhook_url: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    @classmethod
    def create(
        cls, *, amount: Decimal, currency: str, description: str, metadata: dict[str, Any],
        idempotency_key: str, webhook_url: str, now: datetime | None = None,
    ) -> "Payment":
        if not isinstance(metadata, dict):
            raise DomainError("metadata")
        return cls(
            id=uuid.uuid4(),
            amount=normalize_amount(amount),
            currency=ensure_currency(currency),
            description=validate_description(description),
            payment_metadata=canonicalize_metadata(metadata),
            status=PaymentStatus.PENDING,
            idempotency_key=validate_key(idempotency_key),
            webhook_url=validate_webhook(webhook_url),
            created_at=now or datetime.now(timezone.utc),
            processed_at=None,
        )

    def same_request(self, *, amount: Decimal, currency: str, description: str, metadata: dict[str, Any], webhook_url: str) -> bool:
        try:
            return (
                self.amount == normalize_amount(amount)
                and self.currency == ensure_currency(currency)
                and self.description == description
                and self.payment_metadata == canonicalize_metadata(metadata)
                and self.webhook_url == webhook_url
            )
        except (DomainError, InvalidOperation, ValueError):
            return False

    def complete(self, status: PaymentStatus, processed_at: datetime) -> None:
        if self.status != PaymentStatus.PENDING or status not in (PaymentStatus.SUCCEEDED, PaymentStatus.FAILED):
            raise StatusTransitionError("status")
        if processed_at.tzinfo is None:
            raise DomainError("processed_at")
        self.status = status
        self.processed_at = processed_at
