from decimal import Decimal
from typing import Annotated, Any

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field

from app.domain.payment import AMOUNT_MAX, DESCRIPTION_MAX_LENGTH, PaymentCurrency, PaymentStatus, parse_amount


class PaymentCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    amount: Annotated[Decimal, BeforeValidator(parse_amount)] = Field(
        description=f"Положительная сумма до {AMOUNT_MAX} включительно. Не более двух знаков после точки.",
        examples=["1000.50"],
    )
    currency: PaymentCurrency = Field(strict=False)
    description: str = Field(default="", max_length=DESCRIPTION_MAX_LENGTH)
    metadata: dict[str, Any] = Field(default_factory=dict)
    webhook_url: str = Field(description="Публичный HTTPS URL для уведомления о результате.")


class PaymentAccepted(BaseModel):
    payment_id: str
    status: PaymentStatus
    created_at: str


class PaymentDetails(BaseModel):
    payment_id: str
    amount: str
    currency: PaymentCurrency
    description: str
    metadata: dict[str, Any]
    status: PaymentStatus
    idempotency_key: str
    webhook_url: str
    created_at: str
    processed_at: str | None


class PaymentError(BaseModel):
    detail: str
