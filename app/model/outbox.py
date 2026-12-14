import uuid
from datetime import datetime, timezone

from sqlalchemy import DateTime, ForeignKey, Index, String, UniqueConstraint, Uuid, func, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.config import settings
from app.model.base import Base


class OutboxEvent(Base):
    __tablename__ = "outbox"
    __table_args__ = (
        UniqueConstraint("aggregate_id", name="uq_outbox_aggregate_id"),
        Index("ix_outbox_unpublished_created_at", "created_at", postgresql_where=text("published_at IS NULL")),
    )

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    aggregate_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("payments.id", name="fk_outbox_aggregate_id_payments"), nullable=False,
    )
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)
    payload: Mapped[dict[str, str]] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    @classmethod
    def for_payment_created(cls, payment_id: uuid.UUID, created_at: datetime) -> "OutboxEvent":
        return cls(
            id=uuid.uuid4(),
            aggregate_id=payment_id,
            event_type=settings.event_type,
            payload={"payment_id": str(payment_id), "event_type": settings.event_type},
            created_at=created_at,
            published_at=None,
        )

    def mark_published(self, moment: datetime | None = None) -> None:
        if self.published_at is None:
            self.published_at = moment or datetime.now(timezone.utc)
