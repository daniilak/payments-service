from datetime import datetime
from uuid import UUID

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, String, text
from sqlalchemy.orm import Mapped, mapped_column

from app.domain.processing import Processing as DomainProcessing
from app.domain.processing import WebhookState as WebhookState
from app.model.base import Base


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
    current_event_id: Mapped[UUID | None]
    lease_id: Mapped[UUID | None]
    lease_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    gateway_outcome: Mapped[str | None] = mapped_column(String(9))
    gateway_ready_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    webhook_attempt: Mapped[int] = mapped_column(server_default=text("0"))
    webhook_state: Mapped[str] = mapped_column(String(9), server_default="pending")
    webhook_delivered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    def to_domain(self) -> DomainProcessing:
        return DomainProcessing(
            payment_id=self.payment_id,
            current_event_id=self.current_event_id,
            lease_id=self.lease_id,
            lease_until=self.lease_until,
            gateway_outcome=self.gateway_outcome,
            gateway_ready_at=self.gateway_ready_at,
            webhook_attempt=self.webhook_attempt,
            webhook_state=WebhookState(self.webhook_state),
            webhook_delivered_at=self.webhook_delivered_at,
        )

    def apply(self, state: DomainProcessing) -> None:
        self.current_event_id = state.current_event_id
        self.lease_id = state.lease_id
        self.lease_until = state.lease_until
        self.gateway_outcome = state.gateway_outcome
        self.gateway_ready_at = state.gateway_ready_at
        self.webhook_attempt = state.webhook_attempt
        self.webhook_state = state.webhook_state.value
        self.webhook_delivered_at = state.webhook_delivered_at
