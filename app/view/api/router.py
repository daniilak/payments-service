from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException

from app.config import settings
from app.formatting import format_amount, format_utc
from app.presenter.errors import IdempotencyConflict, PaymentNotFound
from app.presenter.payments import PaymentRecord, PaymentService
from app.view.api.auth import IdempotencyKey, require_api_key
from app.view.schemas.payment import PaymentAccepted, PaymentCreateRequest, PaymentDetails

router = APIRouter(prefix=settings.api_prefix, dependencies=[Depends(require_api_key)])
_service: PaymentService | None = None


def configure_payments(service: PaymentService) -> None:
    global _service
    _service = service


def get_service() -> PaymentService:
    if _service is None:
        raise RuntimeError("payment service is not configured")
    return _service


ServiceDep = Annotated[PaymentService, Depends(get_service)]


def accepted(record: PaymentRecord) -> PaymentAccepted:
    return PaymentAccepted(payment_id=str(record.id), status=record.status, created_at=format_utc(record.created_at))


def details(record: PaymentRecord) -> PaymentDetails:
    return PaymentDetails(
        payment_id=str(record.id), amount=format_amount(record.amount), currency=record.currency,
        description=record.description, metadata=record.metadata, status=record.status,
        idempotency_key=record.idempotency_key, webhook_url=record.webhook_url,
        created_at=format_utc(record.created_at),
        processed_at=format_utc(record.processed_at) if record.processed_at else None,
    )


@router.post("/payments", status_code=202, response_model=PaymentAccepted)
async def create_payment(body: PaymentCreateRequest, idempotency_key: IdempotencyKey, service: ServiceDep) -> PaymentAccepted:
    try:
        record = await service.create_payment(
            idempotency_key=idempotency_key, amount=body.amount, currency=body.currency,
            description=body.description, metadata=body.metadata, webhook_url=body.webhook_url,
        )
    except IdempotencyConflict as exc:
        raise HTTPException(status_code=409, detail="Ключ идемпотентности уже использован с другим телом запроса") from exc
    return accepted(record)


@router.get("/payments/{payment_id}", response_model=PaymentDetails)
async def get_payment(payment_id: UUID, service: ServiceDep) -> PaymentDetails:
    try:
        record = await service.get_payment(payment_id)
    except PaymentNotFound as exc:
        raise HTTPException(status_code=404, detail="Платёж не найден") from exc
    return details(record)
