import secrets
from collections.abc import Awaitable, Callable
from typing import Annotated

from fastapi import Depends, Header, HTTPException, Request
from fastapi.security import APIKeyHeader

from app.model.payment import IDEMPOTENCY_KEY_MAX_LENGTH, DomainError, validate_key


def api_key_dependency(api_key: str) -> Callable[..., Awaitable[None]]:
    expected = api_key.encode()
    header = APIKeyHeader(name="X-API-Key", auto_error=False)

    async def require_api_key(
        request: Request,
        x_api_key: Annotated[str | None, Depends(header)],
    ) -> None:
        if (
            x_api_key is None
            or len(request.headers.getlist("X-API-Key")) != 1
            or not secrets.compare_digest(x_api_key.encode(), expected)
        ):
            raise HTTPException(status_code=401, detail="Неверный или отсутствующий API-ключ")

    return require_api_key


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
