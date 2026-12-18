from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from uuid import UUID, uuid4

from app.domain.payment import Payment
from app.failures import BusyError, PermanentError, RetryableError


class WebhookState(StrEnum):
    PENDING = "pending"
    RETRY = "retry"
    REJECTED = "rejected"
    DELIVERED = "delivered"


@dataclass(slots=True)
class Processing:
    payment_id: UUID
    current_event_id: UUID | None = None
    lease_id: UUID | None = None
    lease_until: datetime | None = None
    gateway_outcome: str | None = None
    gateway_ready_at: datetime | None = None
    webhook_attempt: int = 0
    webhook_state: WebhookState = WebhookState.PENDING
    webhook_delivered_at: datetime | None = None

    def claim(
        self,
        attempt: int,
        now: datetime,
        duration: timedelta,
        *,
        event_id: UUID | None = None,
        outbox_event_id: UUID | None = None,
    ) -> UUID | None:
        # A manual replay starts a new event. Even a delayed retry with a higher
        # attempt number must not consume that event's budget or wait on its lease.
        expected = self.current_event_id
        if expected is None and event_id is not None:
            # Legacy payments may have no correlation ID or an already pruned outbox.
            # Bind an unversioned row only to an ID verified against its outbox.
            expected = outbox_event_id
        if expected is not None and expected != event_id:
            return None
        if self.webhook_state == WebhookState.DELIVERED or attempt < self.webhook_attempt:
            return None
        if self.lease_until and self.lease_until > now:
            raise BusyError("payment already claimed")
        # A worker may have crashed after recording the failure but before publishing
        # the retry/DLQ message. Replay its disposition without another HTTP request.
        if self.webhook_state == WebhookState.REJECTED:
            raise PermanentError("webhook rejected")
        if attempt == self.webhook_attempt:
            raise RetryableError("webhook attempt already failed")
        self.current_event_id = expected
        self.lease_id = uuid4()
        self.lease_until = now + duration
        return self.lease_id

    def require_owner(self, token: UUID, now: datetime) -> None:
        if self.lease_id != token or self.lease_until is None or self.lease_until <= now:
            raise BusyError("payment lease lost")

    def finish(self, token: UUID, now: datetime, attempt: int, state: WebhookState) -> None:
        self.require_owner(token, now)
        self.webhook_attempt = attempt
        self.webhook_state = state
        if state == WebhookState.DELIVERED:
            self.webhook_delivered_at = now
        self.lease_id = None
        self.lease_until = None


@dataclass(frozen=True, slots=True)
class LockedPayment:
    payment: Payment
    processing: Processing
    now: datetime
    outbox_event_id: UUID | None = None
