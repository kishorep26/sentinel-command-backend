"""Tables and a constraint for dispatch that stays correct under concurrent requests.

- dispatches: one row per unit sent, unique per incident
- hourly_quota: the global hourly cap, taken with one conditional UPDATE
- sim_clock: the shared clock that lets one process run each simulation tick
- uq_incidents_one_open_per_unit: a unit can have one open incident; the database enforces it
- scenarios, training_sessions: so far only created at startup, never by a migration

The app also creates missing tables at startup, so every step here checks what already exists.
Before the unique index is built, units that were dispatched twice by the old code keep the
incident they are working on; their other open incidents become unassigned and can be
assigned again.

Revision ID: 8c1f4a7d2b90
Revises: dd3f8b903420
Create Date: 2026-12-31
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "8c1f4a7d2b90"
down_revision: str | Sequence[str] | None = "dd3f8b903420"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

OPEN_WITH_UNIT = "status <> 'resolved' AND assigned_agent_id IS NOT NULL"
INDEX = "uq_incidents_one_open_per_unit"


# Kept here as it was when this migration was written; the app has its own copy.
FREE_DOUBLE_DISPATCHED_UNITS = """
    UPDATE incidents SET assigned_agent_id = NULL
    WHERE status <> 'resolved' AND assigned_agent_id IS NOT NULL
      AND id <> COALESCE(
        (SELECT MIN(mine.id) FROM incidents mine
           JOIN agents unit ON unit.id = mine.assigned_agent_id
          WHERE mine.assigned_agent_id = incidents.assigned_agent_id
            AND mine.status <> 'resolved'
            AND unit.current_incident = CAST(mine.id AS VARCHAR)),
        (SELECT MAX(latest.id) FROM incidents latest
          WHERE latest.assigned_agent_id = incidents.assigned_agent_id
            AND latest.status <> 'resolved'))
"""


def upgrade() -> None:
    bind = op.get_bind()
    have = set(sa.inspect(bind).get_table_names())

    if "dispatches" not in have:
        op.create_table(
            "dispatches",
            sa.Column("id", sa.Integer(), nullable=False),
            sa.Column("incident_id", sa.Integer(), nullable=False),
            sa.Column("agent_id", sa.Integer(), nullable=False),
            sa.Column("distance_km", sa.Float(), nullable=False),
            sa.Column("reason", sa.String(), nullable=False),
            sa.Column("created_at", sa.DateTime(), nullable=False),
            sa.PrimaryKeyConstraint("id"),
            sa.UniqueConstraint("incident_id"),
        )
        op.create_index(op.f("ix_dispatches_agent_id"), "dispatches", ["agent_id"])
    if "hourly_quota" not in have:
        op.create_table(
            "hourly_quota",
            sa.Column("bucket", sa.DateTime(), nullable=False),
            sa.Column("used", sa.Integer(), nullable=False),
            sa.PrimaryKeyConstraint("bucket"),
        )
    if "sim_clock" not in have:
        op.create_table(
            "sim_clock",
            sa.Column("id", sa.Integer(), nullable=False),
            sa.Column("last_tick_at", sa.DateTime(), nullable=False),
            sa.PrimaryKeyConstraint("id"),
        )
    if "scenarios" not in have:
        op.create_table(
            "scenarios",
            sa.Column("id", sa.Integer(), nullable=False),
            sa.Column("name", sa.String(), nullable=True),
            sa.Column("description", sa.String(), nullable=True),
            sa.Column("difficulty", sa.String(), nullable=True),
            sa.Column("duration_minutes", sa.Integer(), nullable=True),
            sa.Column("events", sa.JSON(), nullable=True),
            sa.Column("created_by", sa.String(), nullable=True),
            sa.Column("tenant_id", sa.String(), nullable=True),
            sa.Column("is_template", sa.Boolean(), nullable=True),
            sa.Column("created_at", sa.DateTime(), nullable=True),
            sa.Column("updated_at", sa.DateTime(), nullable=True),
            sa.PrimaryKeyConstraint("id"),
        )
        op.create_index(op.f("ix_scenarios_id"), "scenarios", ["id"])
        op.create_index(op.f("ix_scenarios_name"), "scenarios", ["name"])
        op.create_index(op.f("ix_scenarios_tenant_id"), "scenarios", ["tenant_id"])
    if "training_sessions" not in have:
        op.create_table(
            "training_sessions",
            sa.Column("id", sa.Integer(), nullable=False),
            sa.Column("scenario_id", sa.Integer(), nullable=True),
            sa.Column("scenario_name", sa.String(), nullable=True),
            sa.Column("trainee_id", sa.String(), nullable=True),
            sa.Column("trainee_name", sa.String(), nullable=True),
            sa.Column("status", sa.String(), nullable=True),
            sa.Column("score", sa.Integer(), nullable=True),
            sa.Column("max_score", sa.Integer(), nullable=True),
            sa.Column("correct_dispatches", sa.Integer(), nullable=True),
            sa.Column("total_dispatches", sa.Integer(), nullable=True),
            sa.Column("avg_response_ms", sa.Integer(), nullable=True),
            sa.Column("started_at", sa.DateTime(), nullable=True),
            sa.Column("completed_at", sa.DateTime(), nullable=True),
            sa.Column("event_results", sa.JSON(), nullable=True),
            sa.PrimaryKeyConstraint("id"),
        )
        op.create_index(op.f("ix_training_sessions_id"), "training_sessions", ["id"])
        op.create_index(
            op.f("ix_training_sessions_scenario_id"), "training_sessions", ["scenario_id"]
        )
        op.create_index(
            op.f("ix_training_sessions_trainee_id"), "training_sessions", ["trainee_id"]
        )

    if INDEX not in {ix["name"] for ix in sa.inspect(bind).get_indexes("incidents")}:
        bind.execute(sa.text(FREE_DOUBLE_DISPATCHED_UNITS))
        op.create_index(
            INDEX,
            "incidents",
            ["assigned_agent_id"],
            unique=True,
            postgresql_where=sa.text(OPEN_WITH_UNIT),
            sqlite_where=sa.text(OPEN_WITH_UNIT),
        )


def downgrade() -> None:
    # scenarios and training_sessions stay: they existed before this migration on any
    # database the app had started against, and they hold user data.
    op.drop_index(INDEX, table_name="incidents")
    op.drop_table("sim_clock")
    op.drop_table("hourly_quota")
    op.drop_index(op.f("ix_dispatches_agent_id"), table_name="dispatches")
    op.drop_table("dispatches")
