import secrets
from typing import Annotated

from fastapi import Depends, Header, HTTPException, Request
from fastapi.security import APIKeyHeader
from starlette.requests import HTTPConnection

from app.domain.payment import IDEMPOTENCY_KEY_MAX_LENGTH, DomainError, validate_key


def api_key_dependency(api_key: str, *, additional_key: str | None = None) -> APIKeyHeader:
    expected = tuple(key.encode() for key in (api_key, additional_key) if key)

    class CheckedHeader(APIKeyHeader):
        async def __call__(self, request: HTTPConnection) -> str:
            values = request.headers.getlist(self.model.name)
            if len(values) == 1:
                provided = values[0].encode()
                # Evaluate all candidates, including when the primary key matched.
                matches = [secrets.compare_digest(provided, key) for key in expected]
                if any(matches):
                    return values[0]
            raise HTTPException(status_code=401, detail="Неверный или отсутствующий API-ключ")

    return CheckedHeader(name="X-API-Key", scheme_name="APIKeyHeader")


async def require_idempotency_key(
    request: Request,
    idempotency_key: Annotated[str, Header(alias="Idempotency-Key", max_length=IDEMPOTENCY_KEY_MAX_LENGTH)],
) -> str:
    if len(request.headers.getlist("Idempotency-Key")) != 1:
        raise HTTPException(status_code=422, detail="Требуется один заголовок Idempotency-Key")
    try:
        return validate_key(idempotency_key)
    except DomainError as exc:
        raise HTTPException(status_code=422, detail="Некорректный Idempotency-Key") from exc


IdempotencyKey = Annotated[str, Depends(require_idempotency_key)]
