from datetime import UTC, datetime
from decimal import Decimal

from app.domain.payment import normalize_amount


def format_amount(amount: Decimal) -> str:
    return format(normalize_amount(amount), "f")


def format_utc(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.astimezone(UTC).replace(microsecond=0).strftime("%Y-%m-%dT%H:%M:%SZ")
