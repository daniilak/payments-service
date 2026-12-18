"""Fence old Rabbit deliveries after a replay and reject PostgreSQL numeric NaN."""

import sqlalchemy as sa
from alembic import op

revision = "0005_replays"
down_revision = "0004_constraint_names"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.drop_constraint(op.f("ck_payments_amount_positive"), "payments", type_="check")
    op.create_check_constraint("amount_positive", "payments", "amount > 0 AND amount <> 'NaN'::numeric")
    op.add_column("processing", sa.Column("current_event_id", sa.Uuid()))
    op.create_table(
        "dlq_replays",
        sa.Column("source_event_id", sa.Uuid(), primary_key=True),
        sa.Column("payment_id", sa.Uuid(), sa.ForeignKey("payments.id"), nullable=False),
        sa.Column("source", sa.String(6), nullable=False),
        sa.Column("new_event_id", sa.Uuid(), nullable=False, unique=True),
        sa.Column("previous_state", sa.String(9), nullable=False),
        sa.Column("previous_attempt", sa.Integer(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
    )


def downgrade() -> None:
    op.drop_table("dlq_replays")
    op.drop_column("processing", "current_event_id")
    op.drop_constraint(op.f("ck_payments_amount_positive"), "payments", type_="check")
    op.create_check_constraint("amount_positive", "payments", "amount > 0")
