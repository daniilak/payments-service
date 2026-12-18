import json
from collections.abc import AsyncGenerator, Callable, Coroutine
from decimal import Decimal, InvalidOperation
from typing import Any

from fastapi import HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.routing import APIRoute
from fastapi.security import APIKeyHeader

MAX_PAYMENT_BODY_BYTES = 1024 * 1024


def _unique_fields(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("duplicate JSON key")
    return fields


def _reject_constant(token: str) -> None:
    raise ValueError("non-finite JSON number")


class _PaymentRequest(Request):
    async def stream(self) -> AsyncGenerator[bytes, None]:
        length = self.headers.get("content-length")
        if length is not None:
            if not length.isascii() or not length.isdecimal() or len(length) > 20:
                raise HTTPException(status_code=400, detail="Некорректный Content-Length")
            if int(length) > MAX_PAYMENT_BODY_BYTES:
                raise HTTPException(status_code=413, detail="Слишком большое тело запроса")
        size = 0
        async for chunk in super().stream():
            size += len(chunk)
            if size > MAX_PAYMENT_BODY_BYTES:
                raise HTTPException(status_code=413, detail="Слишком большое тело запроса")
            yield chunk

    async def json(self) -> Any:
        # FastAPI calls request.json() before running Pydantic validators.
        # Decimal(str(float)) at that point can already have lost cents.
        try:
            return json.loads(
                (await self.body()).decode("utf-8"),
                parse_float=Decimal,
                parse_constant=_reject_constant,
                object_pairs_hook=_unique_fields,
            )
        except (ValueError, InvalidOperation, RecursionError) as exc:
            raise HTTPException(status_code=422, detail="Некорректный JSON") from exc


def payment_route(authenticate: APIKeyHeader) -> type[APIRoute]:
    class PaymentRoute(APIRoute):
        def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
            handler = super().get_route_handler()

            async def handle(request: Request) -> Response:
                # FastAPI normally reads the entire body before resolving security dependencies.
                if self.body_field is not None:
                    await authenticate(request)
                try:
                    return await handler(_PaymentRequest(request.scope, request.receive))
                except RequestValidationError as exc:
                    # FastAPI's default validation response echoes untrusted input.
                    raise HTTPException(status_code=422, detail="Некорректные параметры платежа") from exc

            return handle

    return PaymentRoute
