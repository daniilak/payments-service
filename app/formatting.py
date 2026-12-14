from datetime import datetime, timezone
from decimal import Decimal

from app.config import settings


def format_amount(amount: Decimal) -> str:
    quantum = Decimal(1).scaleb(-settings.amount_scale)
    return f"{amount.quantize(quantum):.{settings.amount_scale}f}"


def format_utc(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).replace(microsecond=0).strftime("%Y-%m-%dT%H:%M:%SZ")
