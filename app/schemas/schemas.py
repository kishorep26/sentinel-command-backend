from datetime import datetime
from typing import Annotated

from pydantic import BaseModel, PlainSerializer, field_validator


def with_offset(value: datetime) -> datetime:
    """Attach the server's UTC offset to a time stored without one.

    The tables hold `datetime.now()`: the server's local time, no zone. Sent like that, a
    browser reads it in its own zone, so a visitor seven hours west of the server saw every
    time seven hours late. With the offset the instant is unambiguous.
    """
    return value.astimezone() if value.tzinfo is None else value


ServerTime = Annotated[
    datetime, PlainSerializer(lambda value: with_offset(value).isoformat(), return_type=str)
]


class IncidentLoc(BaseModel):
    lat: float
    lon: float

    @field_validator("lat")
    @classmethod
    def validate_lat(cls, v: float) -> float:
        if not -90 <= v <= 90:
            raise ValueError("Latitude must be between -90 and 90")
        return v

    @field_validator("lon")
    @classmethod
    def validate_lon(cls, v: float) -> float:
        if not -180 <= v <= 180:
            raise ValueError("Longitude must be between -180 and 180")
        return v


class IncidentIn(BaseModel):
    type: str
    location: IncidentLoc
    description: str
    status: str | None = "active"


class IncidentOut(BaseModel):
    id: int
    type: str
    location: IncidentLoc
    description: str
    status: str
    timestamp: ServerTime

    model_config = {"from_attributes": True}


class AgentOut(BaseModel):
    id: int
    name: str
    type: str
    icon: str
    status: str
    current_incident: str | None = None
    decision: str | None = None
    response_time: float
    efficiency: float
    total_responses: int
    successful_responses: int
    updated_at: ServerTime | None = None
    lat: float
    lon: float
    fuel: float
    stress: float
    role: str
    status_message: str | None = None

    model_config = {"from_attributes": True}


class StatsOut(BaseModel):
    total_incidents: int
    active_incidents: int
    resolved_incidents: int
    average_response_time: float
    total_agents: int = 0
    active_agents: int = 0

    model_config = {"from_attributes": True}


class IncidentHistoryOut(BaseModel):
    id: int
    incident_id: int | None = None
    agent_id: int | None = None
    event_type: str
    description: str
    timestamp: ServerTime

    model_config = {"from_attributes": True}


class StateUpdate(BaseModel):
    incidents: list[IncidentOut]
    agents: list[AgentOut]
    stats: StatsOut
    history: list[IncidentHistoryOut]
