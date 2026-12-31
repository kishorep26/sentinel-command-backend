"""Tables for the event pipeline: the outbox, the epoch, and the projection.

- event_epoch: which generation of data the tables hold; a reset adds one
- outbox: events written in the same transaction as the change they describe
- incident_facts: what the event stream says happened to each incident

The app also creates missing tables at startup, so every step checks what already exists.

Revision ID: a41c7e9d5b12
Revises: 8c1f4a7d2b90
Create Date: 2026-12-31
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "a41c7e9d5b12"
down_revision: str | Sequence[str] | None = "8c1f4a7d2b90"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    bind = op.get_bind()
    have = set(sa.inspect(bind).get_table_names())

    if "event_epoch" not in have:
        op.create_table(
            "event_epoch",
            sa.Column("id", sa.Integer(), nullable=False),
            sa.Column("epoch", sa.Integer(), nullable=False),
            sa.PrimaryKeyConstraint("id"),
        )
    if bind.execute(sa.text("SELECT count(*) FROM event_epoch")).scalar() == 0:
        bind.execute(sa.text("INSERT INTO event_epoch (id, epoch) VALUES (1, 1)"))

    if "outbox" not in have:
        op.create_table(
            "outbox",
            sa.Column(
                "id", sa.BigInteger().with_variant(sa.Integer(), "sqlite"), nullable=False
            ),
            sa.Column("epoch", sa.Integer(), nullable=False),
            sa.Column("key", sa.String(), nullable=False),
            sa.Column("type", sa.String(), nullable=False),
            sa.Column("payload", sa.JSON(), nullable=False),
            sa.Column("traceparent", sa.String(), nullable=True),
            sa.Column("created_at", sa.DateTime(), nullable=False),
            sa.Column("published_at", sa.DateTime(), nullable=True),
            sa.PrimaryKeyConstraint("id"),
        )
        op.create_index(
            "ix_outbox_unpublished",
            "outbox",
            ["id"],
            postgresql_where=sa.text("published_at IS NULL"),
            sqlite_where=sa.text("published_at IS NULL"),
        )

    if "incident_facts" not in have:
        op.create_table(
            "incident_facts",
            sa.Column("epoch", sa.Integer(), nullable=False),
            sa.Column("incident_id", sa.Integer(), nullable=False),
            sa.Column("type", sa.String(), nullable=True),
            sa.Column("reported_at", sa.DateTime(), nullable=True),
            sa.Column("unit_id", sa.Integer(), nullable=True),
            sa.Column("distance_km", sa.Float(), nullable=True),
            sa.Column("reason", sa.String(), nullable=True),
            sa.Column("dispatched_at", sa.DateTime(), nullable=True),
            sa.Column("resolved_at", sa.DateTime(), nullable=True),
            sa.Column("resolved_how", sa.String(), nullable=True),
            sa.Column("projected_at", sa.DateTime(), nullable=True),
            sa.PrimaryKeyConstraint("epoch", "incident_id"),
        )


def downgrade() -> None:
    op.drop_table("incident_facts")
    op.drop_index("ix_outbox_unpublished", table_name="outbox")
    op.drop_table("outbox")
    op.drop_table("event_epoch")
