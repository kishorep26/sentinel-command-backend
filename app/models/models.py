from datetime import datetime

from sqlalchemy import (
    JSON,
    Boolean,
    Column,
    DateTime,
    Float,
    Index,
    Integer,
    String,
    inspect,
    text,
)
from sqlalchemy.engine import Connection
from sqlalchemy.orm import declarative_base

Base = declarative_base()

ONE_OPEN_INCIDENT_PER_UNIT = "uq_incidents_one_open_per_unit"

# A unit that older code dispatched twice keeps the incident it is working on (or, if it
# points nowhere useful, its latest one). Its other open incidents become unassigned, so
# they can be assigned again. Runs once, just before the unique index is first created.
FREE_DOUBLE_DISPATCHED_UNITS = text(
    """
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
)


class IncidentDB(Base):
    __tablename__ = "incidents"

    id = Column(Integer, primary_key=True, index=True)
    type = Column(String, index=True)
    lat = Column(Float)
    lon = Column(Float)
    description = Column(String)
    status = Column(String, default="active")
    assigned_agent_id = Column(Integer, nullable=True, index=True)
    timestamp = Column(DateTime, default=datetime.now, index=True)
    created_at = Column(DateTime, default=datetime.now)

    # The database refuses a second open incident for the same unit, whatever the code does.
    __table_args__ = (
        Index(
            ONE_OPEN_INCIDENT_PER_UNIT,
            "assigned_agent_id",
            unique=True,
            postgresql_where=text("status <> 'resolved' AND assigned_agent_id IS NOT NULL"),
            sqlite_where=text("status <> 'resolved' AND assigned_agent_id IS NOT NULL"),
        ),
    )


class AgentDB(Base):
    __tablename__ = "agents"

    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, unique=True, index=True)
    type = Column(String, index=True)
    icon = Column(String, nullable=True)
    status = Column(String, default="available")
    current_incident = Column(String, nullable=True)
    decision = Column(String, nullable=True)
    response_time = Column(Float, default=0.0)
    efficiency = Column(Float, default=90.0)
    fuel = Column(Float, default=100.0)
    stress = Column(Float, default=0.0)
    role = Column(String, default="standard")
    status_message = Column(String, nullable=True)
    total_responses = Column(Integer, default=0)
    successful_responses = Column(Integer, default=0)
    updated_at = Column(DateTime, default=datetime.now, onupdate=datetime.now)
    lat = Column(Float, default=0.0)
    lon = Column(Float, default=0.0)


class StatsDB(Base):
    """No longer read or written: the counters were updated read-then-write and drifted under
    concurrent requests. `/stats` counts from `incidents` and `dispatches`. The table stays so
    the schema of existing databases is unchanged."""

    __tablename__ = "stats"

    id = Column(Integer, primary_key=True, index=True)
    total_incidents = Column(Integer, default=0)
    active_incidents = Column(Integer, default=0)
    resolved_incidents = Column(Integer, default=0)
    average_response_time = Column(Float, default=0.0)
    updated_at = Column(DateTime, default=datetime.now, onupdate=datetime.now)


class IncidentHistoryDB(Base):
    __tablename__ = "incident_history"

    id = Column(Integer, primary_key=True, index=True)
    incident_id = Column(Integer, index=True, nullable=True)
    agent_id = Column(Integer, index=True, nullable=True)
    event_type = Column(String)
    description = Column(String)
    timestamp = Column(DateTime, default=datetime.now, index=True)


class DispatchDB(Base):
    """One row per unit sent to an incident. Append-only, so concurrent requests never
    contend on it, and `incident_id` is unique: an incident is dispatched once."""

    __tablename__ = "dispatches"

    id = Column(Integer, primary_key=True)
    incident_id = Column(Integer, nullable=False, unique=True)
    agent_id = Column(Integer, nullable=False, index=True)
    distance_km = Column(Float, nullable=False)
    reason = Column(String, nullable=False)
    created_at = Column(DateTime, default=datetime.now, nullable=False)


class HourlyQuotaDB(Base):
    """Reports accepted in one clock hour. A slot is taken with a single conditional UPDATE,
    so requests that arrive together cannot pass the cap between them."""

    __tablename__ = "hourly_quota"

    bucket = Column(DateTime, primary_key=True)
    used = Column(Integer, nullable=False, default=0)


class SimClockDB(Base):
    """When the simulation last advanced. Whoever moves `last_tick_at` forward runs the tick,
    so several workers or serverless instances share one simulation speed."""

    __tablename__ = "sim_clock"

    id = Column(Integer, primary_key=True)
    last_tick_at = Column(DateTime, nullable=False)


# ── Training Platform ──────────────────────────────────────────────────────────

class ScenarioDB(Base):
    __tablename__ = "scenarios"

    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, index=True)
    description = Column(String)
    difficulty = Column(String, default="intermediate")   # beginner | intermediate | advanced
    duration_minutes = Column(Integer, default=10)
    # List of {at_seconds, type, lat, lon, description}
    events = Column(JSON, default=list)
    created_by = Column(String, nullable=True)            # Clerk user_id
    tenant_id = Column(String, nullable=True, index=True) # Clerk org_id or user_id
    is_template = Column(Boolean, default=False)          # seeded / pre-built
    created_at = Column(DateTime, default=datetime.now)
    updated_at = Column(DateTime, default=datetime.now, onupdate=datetime.now)


class TrainingSessionDB(Base):
    __tablename__ = "training_sessions"

    id = Column(Integer, primary_key=True, index=True)
    scenario_id = Column(Integer, index=True)
    scenario_name = Column(String)
    trainee_id = Column(String, index=True)              # Clerk user_id
    trainee_name = Column(String, nullable=True)
    status = Column(String, default="active")            # active | completed | abandoned
    score = Column(Integer, default=0)
    max_score = Column(Integer, default=0)
    correct_dispatches = Column(Integer, default=0)
    total_dispatches = Column(Integer, default=0)
    avg_response_ms = Column(Integer, default=0)
    started_at = Column(DateTime, default=datetime.now)
    completed_at = Column(DateTime, nullable=True)
    # Detailed per-event breakdown stored as JSON
    event_results = Column(JSON, default=list)


def create_tables(conn: Connection) -> int:
    """Create whatever is missing. Returns how many incidents had to be unassigned.

    `create_all` adds missing tables but never changes one that exists, so a database from
    before the one-open-incident rule would keep running without its index. Hosts that do
    not run migrations (the serverless demo) get it here; `alembic upgrade head` does the same.
    """
    Base.metadata.create_all(bind=conn)
    if ONE_OPEN_INCIDENT_PER_UNIT in {ix["name"] for ix in inspect(conn).get_indexes("incidents")}:
        return 0
    freed = conn.execute(FREE_DOUBLE_DISPATCHED_UNITS).rowcount
    index = next(
        ix for ix in IncidentDB.__table__.indexes if ix.name == ONE_OPEN_INCIDENT_PER_UNIT
    )
    index.create(conn)
    return freed
