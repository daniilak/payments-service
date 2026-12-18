import enum
import math
import re
import uuid
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import CheckConstraint, DateTime, Enum, Numeric, String, Text, UniqueConstraint, Uuid, func, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.model.base import Base
from app.webhook_policy import validate_webhook_url

AMOUNT_MAX = Decimal("9999999999999999.99")
DESCRIPTION_MAX_LENGTH = 1000
IDEMPOTENCY_KEY_MAX_LENGTH = 255


class DomainError(ValueError):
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


def normalize_amount(amount: Decimal) -> Decimal:
    if not isinstance(amount, Decimal) or not amount.is_finite() or not 0 < amount <= AMOUNT_MAX:
        raise DomainError("amount")
    exponent = amount.as_tuple().exponent
    if not isinstance(exponent, int) or exponent < -2:
        raise DomainError("amount")
    return amount.quantize(Decimal("0.01"))


def parse_amount(value: object) -> Decimal:
    if isinstance(value, Decimal):
        return normalize_amount(value)
    if type(value) is int or (isinstance(value, str) and re.fullmatch(r"[0-9]+(?:\.[0-9]{1,2})?", value)):
        return normalize_amount(Decimal(value))
    raise DomainError("amount")


def ensure_currency(value: str) -> PaymentCurrency:
    try:
        return PaymentCurrency(value)
    except ValueError as exc:
        raise DomainError("currency") from exc


def _text(value: str, field: str) -> str:
    # Neither PostgreSQL text nor jsonb can store NUL or unpaired surrogates.
    if not isinstance(value, str) or "\x00" in value:
        raise DomainError(field)
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise DomainError(field) from exc
    return value


def _metadata_value(value: Any, depth: int = 0) -> Any:
    if depth > 64:
        raise DomainError("metadata")
    if isinstance(value, dict):
        return {_text(k, "metadata"): _metadata_value(v, depth + 1) for k, v in value.items()}
    if isinstance(value, list):
        return [_metadata_value(v, depth + 1) for v in value]
    if isinstance(value, str):
        return _text(value, "metadata")
    if value is None or isinstance(value, int):
        return value
    # The JSON parser preserves all decimals. Only allow metadata numbers
    # that round-trip through the driver's standard JSON codec.
    if isinstance(value, Decimal) and value.is_finite():
        number = float(value)
        if math.isfinite(number) and Decimal(str(number)) == value:
            return int(value) if number.is_integer() else number
    if isinstance(value, float) and math.isfinite(value):
        return value
    raise DomainError("metadata")


def _same_metadata(left: object, right: object) -> bool:
    # JSON objects ignore field order. JSON numbers 1 and 1.0 are equal,
    # but Python's plain dict equality would also equate true and 1.
    if isinstance(left, dict):
        return (
            isinstance(right, dict)
            and left.keys() == right.keys()
            and all(_same_metadata(value, right[key]) for key, value in left.items())
        )
    if isinstance(left, list):
        return (
            isinstance(right, list)
            and len(left) == len(right)
            and all(_same_metadata(a, b) for a, b in zip(left, right))
        )
    if isinstance(left, bool) or isinstance(right, bool):
        return left is right
    return left == right


def validate_webhook(url: str) -> str:
    try:
        return validate_webhook_url(_text(url, "webhook_url"))
    except ValueError as exc:
        raise DomainError("webhook_url") from exc


def validate_key(value: str) -> str:
    if not _text(value, "idempotency_key").strip() or len(value) > IDEMPOTENCY_KEY_MAX_LENGTH:
        raise DomainError("idempotency_key")
    return value


def validate_description(value: str) -> str:
    if len(_text(value, "description")) > DESCRIPTION_MAX_LENGTH:
        raise DomainError("description")
    return value


class Payment(Base):
    __tablename__ = "payments"
    __table_args__ = (
        UniqueConstraint("idempotency_key", name="uq_payments_idempotency_key"),
        CheckConstraint("amount > 0", name="amount_positive"),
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
    ) -> "Payment":
        if not isinstance(metadata, dict):
            raise DomainError("metadata")
        return cls(
            id=uuid.uuid4(),
            amount=normalize_amount(amount),
            currency=ensure_currency(currency),
            description=validate_description(description),
            payment_metadata=_metadata_value(metadata),
            status=PaymentStatus.PENDING,
            idempotency_key=validate_key(idempotency_key),
            webhook_url=validate_webhook(webhook_url),
            created_at=now or datetime.now(UTC),
            processed_at=None,
        )

    def same_request(self, other: "Payment") -> bool:
        return (
            self.amount == other.amount
            and self.currency == other.currency
            and self.description == other.description
            and self.webhook_url == other.webhook_url
            and _same_metadata(self.payment_metadata, other.payment_metadata)
        )

    def complete(self, status: PaymentStatus, processed_at: datetime) -> None:
        if self.status != PaymentStatus.PENDING or status not in (PaymentStatus.SUCCEEDED, PaymentStatus.FAILED):
            raise StatusTransitionError("status")
        if not isinstance(processed_at, datetime) or processed_at.utcoffset() is None:
            raise DomainError("processed_at")
        self.status = PaymentStatus(status)
        self.processed_at = processed_at
