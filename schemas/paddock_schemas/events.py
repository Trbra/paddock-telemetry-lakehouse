from datetime import datetime
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field


class SourceSystem(str, Enum):
    AGENT = "agent"
    ACC = "acc"
    IRACING = "iracing"
    ASSETTO_CORSA = "assetto_corsa"
    MOTEC = "motec"
    RESULTS = "results"


class EventType(str, Enum):
    AGENT_TEST = "agent.test"
    TELEMETRY_SAMPLE = "telemetry.sample"
    LAP_COMPLETED = "telemetry.lap_completed"

    SESSION_STARTED = "session.started"
    SESSION_ENDED = "session.ended"

    MOTEC_FILE_DISCOVERED = "motec.file_discovered"
    RESULTS_FILE_DISCOVERED = "results.file_discovered"


class EventEnvelope(BaseModel):
    event_id: str

    schema_version: int = Field(
        default=1,
        ge=1
    )

    event_type: EventType
    source_system: SourceSystem

    agent_id: str

    captured_at_utc: datetime

    session_key: str | None = None

    payload: dict[str, Any]
