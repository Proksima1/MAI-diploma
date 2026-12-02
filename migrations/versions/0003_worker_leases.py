"""Add delayed retries and worker heartbeat history."""

import sqlalchemy as sa
from alembic import op

revision = "0003_worker_leases"
down_revision = "0002_jobs"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("jobs", sa.Column("available_at", sa.DateTime(timezone=True)))
    op.add_column("job_attempts", sa.Column("heartbeat_at", sa.DateTime(timezone=True)))


def downgrade() -> None:
    op.drop_column("job_attempts", "heartbeat_at")
    op.drop_column("jobs", "available_at")
