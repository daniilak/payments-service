import logging
from collections.abc import Callable
from datetime import timedelta
from typing import Protocol
from uuid import UUID

from app.config import Settings
from app.failures import PermanentError
from app.payment_events import OutboxClaim, PaymentCreated

logger = logging.getLogger(__name__)


class OutboxStore(Protocol):
    async def claim(self, lease: timedelta) -> OutboxClaim | None: ...

    async def finish(
        self,
        claim: OutboxClaim,
        *,
        error: str | None = None,
        retry_in: timedelta | None = None,
    ) -> bool: ...

    async def prune(self, retention: timedelta, limit: int) -> None: ...


class EventPublisher(Protocol):
    async def publish_created(self, event: PaymentCreated, event_id: UUID) -> None: ...


class OutboxRelay:
    def __init__(
        self,
        store: OutboxStore,
        publisher: EventPublisher,
        settings: Settings,
        *,
        on_publish: Callable[[UUID, bool], None] | None = None,
    ) -> None:
        self._store = store
        self._publisher = publisher
        self._settings = settings
        self._on_publish = on_publish

    async def publish_pending(self) -> None:
        batch = self._settings.outbox_batch_limit
        lease = timedelta(seconds=self._settings.outbox_lease_seconds)
        for _ in range(batch):
            claim = await self._store.claim(lease)
            if claim is None:
                break
            await self._publish(claim)
        await self._store.prune(timedelta(seconds=self._settings.outbox_retention_seconds), batch)

    async def _publish(self, claim: OutboxClaim) -> None:
        error = None
        retry_in = None
        try:
            event = PaymentCreated.model_validate(claim.payload)
            if event.payment_id != claim.aggregate_id or event.event_type != claim.event_type:
                raise PermanentError("event does not match outbox row")
        except (ValueError, PermanentError):
            error = "InvalidEvent"
        else:
            try:
                await self._publisher.publish_created(event, claim.id)
            except PermanentError:
                error = "PermanentError"
            except Exception as exc:
                # Isolate any publisher failure to this row. Do not persist broker URLs or payloads.
                error = type(exc).__name__[:128]
                if claim.attempts + 1 < self._settings.outbox_max_attempts:
                    retry_in = timedelta(seconds=2**claim.attempts if claim.attempts < 9 else 300)
            # An idle batch and an invalid payload say nothing about the broker route.
            if self._on_publish is not None:
                self._on_publish(claim.id, error is None)

        if not await self._store.finish(claim, error=error, retry_in=retry_in):
            logger.warning("Outbox lease lost event=%s", claim.id)
        elif error is not None:
            logger.log(
                logging.WARNING if retry_in else logging.ERROR,
                "Outbox publish failed event=%s attempt=%d error=%s retry_in=%s",
                claim.id,
                claim.attempts + 1,
                error,
                retry_in,
            )
