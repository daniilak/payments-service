import secrets
from typing import Annotated

from fastapi import Depends, Header, HTTPException

from app.config import settings


async def require_api_key(x_api_key: Annotated[str | None, Header(alias="X-API-Key")] = None) -> None:
    if x_api_key is None or not secrets.compare_digest(x_api_key.encode(), settings.api_key.encode()):
        raise HTTPException(status_code=401, detail="Неверный или отсутствующий API-ключ")


async def require_idempotency_key(
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
) -> str:
    if (
        idempotency_key is None
        or idempotency_key.strip() == ""
        or len(idempotency_key) > settings.idempotency_key_max_length
    ):
        raise HTTPException(status_code=422, detail="Заголовок Idempotency-Key обязателен")
    return idempotency_key


IdempotencyKey = Annotated[str, Depends(require_idempotency_key)]
