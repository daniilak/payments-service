"""Remove the duplicated prefix from legacy payment constraints."""

from alembic import op

revision = "0004_constraint_names"
down_revision = "0003_processing"
branch_labels = None
depends_on = None


def upgrade() -> None:
    for name in ("amount_positive", "status_processed_at"):
        op.execute(f"ALTER TABLE payments RENAME CONSTRAINT ck_payments_ck_payments_{name} TO ck_payments_{name}")


def downgrade() -> None:
    for name in ("amount_positive", "status_processed_at"):
        op.execute(f"ALTER TABLE payments RENAME CONSTRAINT ck_payments_{name} TO ck_payments_ck_payments_{name}")
