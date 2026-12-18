import enum
import math
import re
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Context, Decimal
from typing import Any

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


def normalize_amount(amount: Decimal) -> Decimal:
    if not isinstance(amount, Decimal) or not amount.is_finite() or not 0 < amount <= AMOUNT_MAX:
        raise DomainError("amount")
    exponent = amount.as_tuple().exponent
    if not isinstance(exponent, int) or exponent < -2:
        raise DomainError("amount")
    # Match NUMERIC(18, 2) even when the caller uses a lower decimal precision.
    return amount.quantize(Decimal("0.01"), context=Context(prec=18))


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
    if (
        not _text(value, "idempotency_key").strip()
        or not value.isprintable()
        or len(value) > IDEMPOTENCY_KEY_MAX_LENGTH
    ):
        raise DomainError("idempotency_key")
    return value


def validate_description(value: str) -> str:
    if len(_text(value, "description")) > DESCRIPTION_MAX_LENGTH:
        raise DomainError("description")
    return value


@dataclass(slots=True)
class Payment:
    id: uuid.UUID
    amount: Decimal
    currency: PaymentCurrency
    description: str
    payment_metadata: dict[str, Any]
    status: PaymentStatus
    idempotency_key: str
    webhook_url: str
    created_at: datetime
    processed_at: datetime | None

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
        if now is not None and (not isinstance(now, datetime) or now.utcoffset() is None):
            raise DomainError("created_at")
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
