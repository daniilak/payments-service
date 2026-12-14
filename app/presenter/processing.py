import asyncio
import logging
import random
import uuid
from datetime import datetime, timezone
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import settings
from app.formatting import format_amount, format_utc
from app.model.payment import PaymentStatus
from app.model.repositories import PaymentRepository
from app.presenter.integrations.broker import RabbitPublisher
from app.presenter.integrations.webhook import WebhookClient
from app.presenter.payments import PaymentRecord, snapshot

logger = logging.getLogger(__name__)


class PaymentProcessor:
    def __init__(
        self, session_factory: async_sessionmaker[AsyncSession], publisher: RabbitPublisher, webhook: WebhookClient,
    ) -> None:
        self._session_factory = session_factory
        self._publisher = publisher
        self._webhook = webhook

    async def handle(self, payment_id: uuid.UUID, attempt: int, message: dict[str, Any]) -> None:
        record = await self._load(payment_id)
        if record is None:
            logger.info("payment %s missing", payment_id)
            return
        if record.status == PaymentStatus.PENDING.value:
            await self._emulate(payment_id)
            record = await self._load(payment_id)
            if record is None:
                return
            if record.status == PaymentStatus.PENDING.value:
                raise RuntimeError("payment stayed pending")
        if not await self._webhook.deliver(record.webhook_url, _body(record)):
            logger.warning("webhook failed payment=%s attempt=%s", payment_id, attempt)
            await self._publisher.schedule_failed_attempt(dict(message), attempt)
            return
        logger.info("webhook delivered payment=%s status=%s", payment_id, record.status)

    async def _load(self, payment_id: uuid.UUID) -> PaymentRecord | None:
        async with self._session_factory() as session:
            payment = await PaymentRepository(session).get_by_id(payment_id)
            return None if payment is None else snapshot(payment)

    async def _emulate(self, payment_id: uuid.UUID) -> None:
        await asyncio.sleep(random.uniform(settings.gateway_delay_min_seconds, settings.gateway_delay_max_seconds))
        outcome = (
            PaymentStatus.SUCCEEDED
            if random.random() < settings.gateway_success_probability
            else PaymentStatus.FAILED
        )
        async with self._session_factory() as session:
            async with session.begin():
                payment = await PaymentRepository(session).get_for_update(payment_id)
                if payment is None or payment.status != PaymentStatus.PENDING:
                    return
                payment.complete(outcome, datetime.now(timezone.utc))
        logger.info("gateway payment=%s status=%s", payment_id, outcome.value)


def _body(record: PaymentRecord) -> dict[str, str]:
    if record.processed_at is None:
        raise RuntimeError("processed_at is empty")
    return {
        "payment_id": str(record.id),
        "status": record.status,
        "amount": format_amount(record.amount),
        "currency": record.currency,
        "processed_at": format_utc(record.processed_at),
    }
