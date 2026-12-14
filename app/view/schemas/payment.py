from typing import Any

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.config import settings
from app.model.payment import DomainError, ensure_currency, parse_amount, validate_description, validate_webhook


class PaymentCreateRequest(BaseModel):
    model_config = ConfigDict(extra="ignore")

    amount: Any
    currency: str
    description: str = ""
    metadata: dict[str, Any] = Field(default_factory=dict)
    webhook_url: str

    @model_validator(mode="before")
    @classmethod
    def normalize(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        payload = dict(data)
        payload["description"] = payload.get("description") or ""
        payload["metadata"] = payload.get("metadata") or {}
        try:
            payload["amount"] = parse_amount(payload.get("amount"))
            payload["currency"] = ensure_currency(str(payload.get("currency"))).value
            payload["description"] = validate_description(payload["description"])
            payload["webhook_url"] = validate_webhook(str(payload.get("webhook_url", "")))
            if not isinstance(payload["metadata"], dict):
                raise DomainError("metadata")
        except DomainError as exc:
            raise ValueError(str(exc)) from exc
        return payload


class PaymentAccepted(BaseModel):
    payment_id: str
    status: str
    created_at: str


class PaymentDetails(BaseModel):
    payment_id: str
    amount: str
    currency: str
    description: str
    metadata: dict[str, Any]
    status: str
    idempotency_key: str
    webhook_url: str
    created_at: str
    processed_at: str | None
