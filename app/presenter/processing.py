import asyncio
import logging
from contextlib import AbstractAsyncContextManager
from datetime import timedelta
from typing import Protocol
from uuid import UUID

from app.domain.payment import PaymentStatus
from app.domain.processing import LockedPayment, WebhookState
from app.failures import PermanentError, RetryableError
from app.formatting import format_amount, format_utc
from app.presenter.payments import PaymentRecord, snapshot

logger = logging.getLogger(__name__)


class ProcessingStore(Protocol):
    def locked(self, payment_id: UUID, *, check_event: bool = False) -> AbstractAsyncContextManager[LockedPayment]: ...


class GatewayEmulator(Protocol):
    """Pure local decision. Waiting for it to take effect happens outside the lock."""

    def plan(self, idempotency_key: UUID) -> tuple[PaymentStatus, timedelta]: ...


class Webhook(Protocol):
    async def deliver(self, url: str, payment_id: UUID, body: dict[str, str]) -> None: ...


class PaymentProcessor:
    def __init__(
        self,
        store: ProcessingStore,
        gateway: GatewayEmulator,
        webhook: Webhook,
        *,
        lease_seconds: int,
        retry_limit: int,
    ) -> None:
        self._store = store
        self._gateway = gateway
        self._webhook = webhook
        self._lease = timedelta(seconds=lease_seconds)
        self._retry_limit = retry_limit

    async def handle(self, payment_id: UUID, attempt: int, event_id: UUID | None = None) -> None:
        if not 1 <= attempt <= self._retry_limit:
            raise PermanentError("invalid processing attempt")
        async with self._store.locked(payment_id, check_event=event_id is not None) as work:
            token = work.processing.claim(
                attempt, work.now, self._lease, event_id=event_id, outbox_event_id=work.outbox_event_id
            )
            if token is None:
                return
            if work.payment.status == PaymentStatus.PENDING:
                delay = self._prepare_gateway(work)
                record = None
            else:
                record = snapshot(work.payment)

        if record is None:
            await asyncio.sleep(delay)
            record = await self._complete_gateway(payment_id, token)
            logger.info("gateway payment=%s status=%s", payment_id, record.status)

        try:
            await self._webhook.deliver(record.webhook_url, payment_id, _body(record))
        except PermanentError:
            await self._finish(payment_id, token, attempt, WebhookState.REJECTED)
            raise
        except RetryableError:
            state = WebhookState.RETRY if attempt < self._retry_limit else WebhookState.REJECTED
            await self._finish(payment_id, token, attempt, state)
            raise
        await self._finish(payment_id, token, attempt, WebhookState.DELIVERED)
        logger.info("webhook delivered payment=%s attempt=%s", payment_id, attempt)

    def _prepare_gateway(self, work: LockedPayment) -> float:
        processing = work.processing
        if processing.gateway_ready_at is None:
            outcome, delay = self._gateway.plan(work.payment.id)
            processing.gateway_outcome = outcome.value
            processing.gateway_ready_at = work.now + delay
        return max(0, (processing.gateway_ready_at - work.now).total_seconds())

    async def _complete_gateway(self, payment_id: UUID, token: UUID) -> PaymentRecord:
        async with self._store.locked(payment_id) as work:
            work.processing.require_owner(token, work.now)
            outcome = work.processing.gateway_outcome
            if outcome is None:
                raise PermanentError("missing persisted gateway outcome")
            work.payment.complete(PaymentStatus(outcome), work.now)
            work.processing.lease_until = work.now + self._lease
            return snapshot(work.payment)

    async def _finish(self, payment_id: UUID, token: UUID, attempt: int, state: WebhookState) -> None:
        async with self._store.locked(payment_id) as work:
            work.processing.finish(token, work.now, attempt, state)


def _body(record: PaymentRecord) -> dict[str, str]:
    if record.processed_at is None:
        raise PermanentError("payment has no processing timestamp")
    return {
        "payment_id": str(record.id),
        "status": record.status,
        "amount": format_amount(record.amount),
        "currency": record.currency,
        "processed_at": format_utc(record.processed_at),
    }
