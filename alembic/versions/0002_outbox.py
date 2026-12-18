"""Recoverable outbox leases, bounded retries and retention."""

import sqlalchemy as sa
from alembic import op

revision = "0002_outbox"
down_revision = "0001_payments_outbox"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "outbox",
        sa.Column("next_attempt_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
    )
    op.add_column("outbox", sa.Column("lease_token", sa.Uuid()))
    op.add_column("outbox", sa.Column("attempts", sa.Integer(), nullable=False, server_default=sa.text("0")))
    op.add_column("outbox", sa.Column("last_error", sa.String(128)))
    op.add_column("outbox", sa.Column("failed_at", sa.DateTime(timezone=True)))
    op.create_index(
        "ix_outbox_due",
        "outbox",
        ["next_attempt_at", "created_at", "id"],
        postgresql_where=sa.text("published_at IS NULL AND failed_at IS NULL"),
    )
    op.create_index(
        "ix_outbox_published_at",
        "outbox",
        ["published_at"],
        postgresql_where=sa.text("published_at IS NOT NULL"),
    )
    op.drop_index("ix_outbox_unpublished_created_at", table_name="outbox")


def downgrade() -> None:
    op.create_index(
        "ix_outbox_unpublished_created_at",
        "outbox",
        ["created_at"],
        postgresql_where=sa.text("published_at IS NULL"),
    )
    op.drop_index("ix_outbox_published_at", table_name="outbox")
    op.drop_index("ix_outbox_due", table_name="outbox")
    for name in ("failed_at", "last_error", "attempts", "lease_token", "next_attempt_at"):
        op.drop_column("outbox", name)
