from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from uuid import UUID, uuid4

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, String, text
from sqlalchemy.orm import Mapped, mapped_column

from app.failures import BusyError, PermanentError, RetryableError
from app.model.base import Base
from app.model.payment import Payment


class WebhookState(StrEnum):
    PENDING = "pending"
    RETRY = "retry"
    REJECTED = "rejected"
    DELIVERED = "delivered"


class Processing(Base):
    __tablename__ = "processing"
    __table_args__ = (
        CheckConstraint("(lease_id IS NULL) = (lease_until IS NULL)", name="lease"),
        CheckConstraint(
            "(gateway_outcome IS NULL) = (gateway_ready_at IS NULL) AND gateway_outcome IN ('succeeded', 'failed')",
            name="gateway",
        ),
        CheckConstraint(
            "webhook_state IN ('pending', 'retry', 'rejected', 'delivered') "
            "AND (webhook_state = 'delivered') = (webhook_delivered_at IS NOT NULL) "
            "AND (webhook_state = 'pending') = (webhook_attempt = 0) AND webhook_attempt >= 0",
            name="webhook",
        ),
    )

    payment_id: Mapped[UUID] = mapped_column(ForeignKey("payments.id"), primary_key=True)
    lease_id: Mapped[UUID | None]
    lease_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    gateway_outcome: Mapped[str | None] = mapped_column(String(9))
    gateway_ready_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    webhook_attempt: Mapped[int] = mapped_column(server_default=text("0"))
    webhook_state: Mapped[str] = mapped_column(String(9), server_default="pending")
    webhook_delivered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    def claim(self, attempt: int, now: datetime, duration: timedelta) -> UUID | None:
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
