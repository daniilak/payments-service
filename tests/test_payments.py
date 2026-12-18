import json
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal, localcontext
from uuid import uuid4

import httpx
import pytest
from fastapi import FastAPI

from app.domain.payment import DomainError, Payment, PaymentStatus, StatusTransitionError, parse_amount
from app.formatting import format_amount, format_utc
from app.model.payment import Payment as PaymentRow
from app.presenter.payments import PaymentService
from app.view.api.json_body import MAX_PAYMENT_BODY_BYTES
from app.view.api.router import create_router

URL = "/api/v1/payments"
BODY = {"amount": "10.50", "currency": "RUB", "webhook_url": "https://client.example/hook"}


class MemoryStore:
    def __init__(self):
        self.payments = {}

    async def insert_or_get(self, payment):
        return self.payments.setdefault(payment.idempotency_key, payment)

    async def get_by_id(self, payment_id):
        return next((p for p in self.payments.values() if p.id == payment_id), None)


@pytest.fixture
def store():
    return MemoryStore()


@pytest.fixture
async def client(settings, store):
    app = FastAPI()
    app.include_router(create_router(PaymentService(store), settings.api_key, settings.api_prefix))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app),
        base_url="http://test",
        headers={"X-API-Key": settings.api_key, "Idempotency-Key": "order-42"},
    ) as http:
        yield http


@pytest.mark.parametrize("outcome", [PaymentStatus.SUCCEEDED, PaymentStatus.FAILED])
def test_payment_can_only_complete_once(outcome):
    payment = Payment.create(**{**BODY, "amount": Decimal("10.50")}, description="", metadata={}, idempotency_key="k")
    moment = datetime(2026, 1, 1, 11, 30, 45, 123, tzinfo=timezone(timedelta(hours=3)))
    with pytest.raises(StatusTransitionError):
        payment.complete(PaymentStatus.PENDING, moment)
    with pytest.raises(DomainError):
        payment.complete(outcome, moment.replace(tzinfo=None))
    assert payment.status == PaymentStatus.PENDING and payment.processed_at is None
    payment.complete(outcome, moment)
    assert payment.status == outcome
    assert format_utc(payment.processed_at) == "2026-01-01T08:30:45Z"
    for new_status in PaymentStatus:
        with pytest.raises(StatusTransitionError):
            payment.complete(new_status, moment)


def test_no_rounding_or_binary_float_inputs():
    with localcontext(prec=6):
        assert format_amount(parse_amount("9999999999999999.99")) == "9999999999999999.99"
    assert format_amount(parse_amount(10)) == "10.00"
    assert format_amount(parse_amount("0.01")) == "0.01"
    for invalid in (1.23, True, None, "1_000", "1.000", Decimal("NaN"), Decimal("Infinity"), Decimal("0.001")):
        with pytest.raises(DomainError):
            parse_amount(invalid)


def test_domain_and_orm_do_not_share_mutable_state():
    payment = Payment.create(
        **{**BODY, "amount": Decimal("10.50")},
        description="",
        metadata={"nested": [{"quantity": 3}]},
        idempotency_key="key",
    )
    row = PaymentRow.from_domain(payment)
    restored = row.to_domain()
    assert restored == payment
    assert not hasattr(restored, "_sa_instance_state")
    restored.payment_metadata["nested"][0]["quantity"] = 4
    row.payment_metadata["nested"][0]["quantity"] = 5
    assert payment.payment_metadata["nested"][0]["quantity"] == 3
    assert restored.payment_metadata["nested"][0]["quantity"] == 4
    restored.complete(PaymentStatus.SUCCEEDED, datetime.now(UTC))
    assert row.status == payment.status == PaymentStatus.PENDING


def test_creation_requires_an_aware_timestamp():
    with pytest.raises(DomainError, match="created_at"):
        Payment.create(
            **{**BODY, "amount": Decimal("10.50")},
            description="",
            metadata={},
            idempotency_key="key",
            now=datetime(2026, 1, 1),
        )


async def test_router_instances_do_not_share_auth_or_state(client, store):
    other = FastAPI()
    other.include_router(create_router(PaymentService(MemoryStore()), "another-key", "/api/v1"))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(other), base_url="http://test") as other_client:
        created = await client.post(URL, json=BODY)
        assert created.status_code == 202
        path = f"{URL}/{created.json()['payment_id']}"
        assert (await other_client.get(path, headers=client.headers)).status_code == 401
        assert (await other_client.get(path, headers={"X-API-Key": "another-key"})).status_code == 404
        assert "order-42" in store.payments


async def test_schema_documents_auth_and_errors(client):
    schema = (await client.get("/openapi.json")).json()
    post = schema["paths"][URL]["post"]
    assert post["security"]
    assert {"202", "401", "409", "413", "422", "503"} <= post["responses"].keys()
    key = next(p for p in post["parameters"] if p["name"] == "Idempotency-Key")
    assert key["required"] and key["schema"]["maxLength"] == 255
    amount = schema["components"]["schemas"]["PaymentCreateRequest"]["properties"]["amount"]
    assert {item["type"] for item in amount["anyOf"]} == {"number", "string"}


async def test_post_get_and_replay_after_completion(client, store):
    metadata = {"items": [True, {"count": 2}], "discount": 0.25}
    body = dict(BODY, metadata=metadata, description="Заказ 42")
    first = await client.post(URL, json=body)
    assert first.status_code == 202
    accepted = first.json()
    assert accepted.keys() == {"payment_id", "status", "created_at"}
    assert accepted["status"] == "pending" and accepted["created_at"].endswith("Z")
    path = f"{URL}/{accepted['payment_id']}"
    assert (await client.get(path)).json() == {
        **accepted,
        **body,
        "idempotency_key": "order-42",
        "processed_at": None,
    }
    store.payments["order-42"].complete(PaymentStatus.SUCCEEDED, datetime.now(UTC))
    # Older records stored integral JSON numbers as floats.
    store.payments["order-42"].payment_metadata["items"][1]["count"] = 2.0
    reordered = dict(body, metadata=dict(reversed(metadata.items())), amount="10.5")
    replay = await client.post(URL, json=reordered)
    assert replay.status_code == 202
    assert replay.json() == {**accepted, "status": "succeeded"}
    assert (await client.get(path)).json()["processed_at"].endswith("Z")
    for changes in (
        {"amount": "10.51"},
        {"currency": "USD"},
        {"description": ""},
        {"metadata": {**metadata, "items": [1, {"count": 2}]}},
        {"metadata": {**metadata, "items": [True]}},
        {"webhook_url": "https://other.example/hook"},
    ):
        assert (await client.post(URL, json={**body, **changes})).status_code == 409


async def test_exact_json_number_and_upper_limits(client):
    headers = {"Idempotency-Key": "k" * 255, "Content-Type": "application/json"}
    body = dict(BODY, amount="9999999999999999.99", description="я" * 1000)
    raw = json.dumps(body).replace('"9999999999999999.99"', "9999999999999999.99")
    response = await client.post(URL, content=raw, headers=headers)
    assert response.status_code == 202
    payment_id = response.json()["payment_id"]
    assert (await client.get(f"{URL}/{payment_id}")).json()["amount"] == body["amount"]
    assert (await client.post(URL, json=body, headers=headers)).json() == response.json()


async def test_auth_and_idempotency_headers(client, settings):
    path = f"{URL}/{uuid4()}"
    assert (await client.get(path)).status_code == 404
    assert (await client.get(f"{URL}/bad-id")).status_code == 422
    for key in ("", " ", "k" * 256, "order\t42"):
        assert (await client.post(URL, json=BODY, headers={"Idempotency-Key": key})).status_code == 422
    doubled = [("Idempotency-Key", "one"), ("Idempotency-Key", "two")]
    assert (await client.post(URL, json=BODY, headers=doubled)).status_code == 422
    del client.headers["Idempotency-Key"]
    assert (await client.post(URL, json=BODY)).status_code == 422
    del client.headers["X-API-Key"]
    for headers in ({}, {"X-API-Key": "wrong"}, [("X-API-Key", settings.api_key), ("X-API-Key", "other")]):
        assert (await client.post(URL, json=BODY, headers=headers)).status_code == 401
        assert (await client.get(path, headers=headers)).status_code == 401


async def test_auth_precedes_body_read_and_json_parsing(client, store):
    del client.headers["X-API-Key"]
    headers = {"Content-Type": "application/json"}

    async def unreadable():
        pytest.fail("unauthenticated body was read")
        yield b""

    for body in (b"{", b"{}", unreadable(), b"x" * (MAX_PAYMENT_BODY_BYTES + 1)):
        assert (await client.post(URL, content=body, headers=headers)).status_code == 401
    assert not store.payments


async def test_post_size_limit_including_chunked_requests(client, store):
    headers = {"Content-Type": "application/json"}
    exact = json.dumps(BODY).encode().ljust(MAX_PAYMENT_BODY_BYTES)

    async def chunks():
        yield exact
        yield b" "
        pytest.fail("request was read beyond the limit")

    for body in (exact + b" ", chunks()):
        result = await client.post(URL, content=body, headers=headers)
        assert result.status_code == 413
        assert result.json().keys() == {"detail"}
    assert not store.payments
    assert (await client.post(URL, content=exact, headers=headers)).status_code == 202


@pytest.mark.parametrize(
    "invalid",
    [
        {"amount": 0},
        {"amount": -1},
        {"amount": "10000000000000000"},
        {"amount": True},
        {"currency": "GBP"},
        {"currency": False},
        {"description": None},
        {"description": 0},
        {"description": "a" * 1001},
        {"description": "\0"},
        {"metadata": None},
        {"metadata": []},
        {"metadata": {"a": [{"b": "\0"}]}},
        {"metadata": {"n": 1e-300, "\0": True}},
        {"webhook_url": False},
        {"webhook_url": "http://client.example/hook"},
        {"webhook_url": "https://127.0.0.1/"},
        {"unknown": "secret"},
    ],
)
async def test_reject_malformed_fields_without_echoing_body(client, store, invalid):
    payload = {**BODY, "description": "secret", **invalid}
    response = await client.post(URL, json=payload)
    assert response.status_code == 422
    assert "secret" not in response.text
    assert not store.payments


@pytest.mark.parametrize(
    "fragment",
    [
        '"amount":1.000000000000000001',
        '"amount":1e999999999999999999999',
        '"amount":1e99',
        '"amount":1e-99',
        '"amount":NaN',
        '"amount":Infinity',
        '"amount":1,"amount":2',
        '"amount":1,"metadata":{"n":1e999}',
        '"amount":1,"metadata":{"n":1.000000000000000001}',
        '"amount":1,"description":"\\ud800"',
        '"amount":1,"metadata":{"n":' + "[" * 70 + "]" * 70 + "}",
        '"amount":',
    ],
)
async def test_invalid_raw_json_is_never_rounded_or_saved(client, store, fragment):
    payload = '{"currency":"EUR","webhook_url":"https://client.example/private",' + fragment + "}"
    response = await client.post(URL, content=payload, headers={"Content-Type": "application/json"})
    assert response.status_code == 422
    assert "private" not in response.text
    assert not store.payments
