"""Durable gateway decisions, processing leases and webhook disposition."""

import sqlalchemy as sa
from alembic import op

revision = "0003_processing"
down_revision = "0002_outbox"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "processing",
        sa.Column("payment_id", sa.Uuid(), sa.ForeignKey("payments.id"), primary_key=True),
        sa.Column("lease_id", sa.Uuid()),
        sa.Column("lease_until", sa.DateTime(timezone=True)),
        sa.Column("gateway_outcome", sa.String(9)),
        sa.Column("gateway_ready_at", sa.DateTime(timezone=True)),
        sa.Column("webhook_attempt", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("webhook_state", sa.String(9), nullable=False, server_default="pending"),
        sa.Column("webhook_delivered_at", sa.DateTime(timezone=True)),
        sa.CheckConstraint("(lease_id IS NULL) = (lease_until IS NULL)", name="lease"),
        sa.CheckConstraint(
            "(gateway_outcome IS NULL) = (gateway_ready_at IS NULL) AND gateway_outcome IN ('succeeded', 'failed')",
            name="gateway",
        ),
        sa.CheckConstraint(
            "webhook_state IN ('pending', 'retry', 'rejected', 'delivered') "
            "AND (webhook_state = 'delivered') = (webhook_delivered_at IS NOT NULL) "
            "AND (webhook_state = 'pending') = (webhook_attempt = 0) AND webhook_attempt >= 0",
            name="webhook",
        ),
    )


def downgrade() -> None:
    op.drop_table("processing")
