from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException

from app.formatting import format_amount, format_utc
from app.model.payment import DomainError
from app.presenter.errors import IdempotencyConflict, PaymentNotFound
from app.presenter.payments import PaymentRecord, PaymentService
from app.view.api.auth import IdempotencyKey, api_key_dependency
from app.view.api.json_body import PaymentRoute
from app.view.schemas.payment import PaymentAccepted, PaymentCreateRequest, PaymentDetails, PaymentError


def accepted(record: PaymentRecord) -> PaymentAccepted:
    return PaymentAccepted(payment_id=str(record.id), status=record.status, created_at=format_utc(record.created_at))


def details(record: PaymentRecord) -> PaymentDetails:
    return PaymentDetails(
        payment_id=str(record.id),
        amount=format_amount(record.amount),
        currency=record.currency,
        description=record.description,
        metadata=record.metadata,
        status=record.status,
        idempotency_key=record.idempotency_key,
        webhook_url=record.webhook_url,
        created_at=format_utc(record.created_at),
        processed_at=format_utc(record.processed_at) if record.processed_at else None,
    )


def create_router(service: PaymentService, api_key: str, prefix: str) -> APIRouter:
    router = APIRouter(
        prefix=prefix,
        dependencies=[Depends(api_key_dependency(api_key))],
        route_class=PaymentRoute,
        responses={
            401: {"model": PaymentError, "description": "Неверный или отсутствующий API-ключ"},
            422: {"model": PaymentError, "description": "Некорректные параметры запроса"},
        },
    )

    @router.post(
        "/payments",
        status_code=202,
        response_model=PaymentAccepted,
        responses={409: {"model": PaymentError, "description": "Другой платёж с тем же Idempotency-Key"}},
    )
    async def create_payment(body: PaymentCreateRequest, idempotency_key: IdempotencyKey) -> PaymentAccepted:
        try:
            record = await service.create_payment(
                idempotency_key=idempotency_key,
                amount=body.amount,
                currency=body.currency,
                description=body.description,
                metadata=body.metadata,
                webhook_url=body.webhook_url,
            )
        except IdempotencyConflict as exc:
            raise HTTPException(
                status_code=409,
                detail="Ключ идемпотентности уже использован с другим телом запроса",
            ) from exc
        except DomainError as exc:
            raise HTTPException(status_code=422, detail="Некорректные параметры платежа") from exc
        return accepted(record)

    @router.get(
        "/payments/{payment_id}",
        response_model=PaymentDetails,
        responses={404: {"model": PaymentError, "description": "Платёж не найден"}},
    )
    async def get_payment(payment_id: UUID) -> PaymentDetails:
        try:
            record = await service.get_payment(payment_id)
        except PaymentNotFound as exc:
            raise HTTPException(status_code=404, detail="Платёж не найден") from exc
        return details(record)

    return router
