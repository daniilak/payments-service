import json
from collections.abc import Callable, Coroutine
from decimal import Decimal, InvalidOperation
from typing import Any

from fastapi import HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.routing import APIRoute


def _unique_fields(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("duplicate JSON key")
    return fields


def _reject_constant(token: str) -> None:
    raise ValueError("non-finite JSON number")


class _PaymentRequest(Request):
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


class PaymentRoute(APIRoute):
    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        handler = super().get_route_handler()

        async def handle(request: Request) -> Response:
            try:
                return await handler(_PaymentRequest(request.scope, request.receive))
            except RequestValidationError as exc:
                # FastAPI's default validation response echoes untrusted input.
                raise HTTPException(status_code=422, detail="Некорректные параметры платежа") from exc

        return handle
