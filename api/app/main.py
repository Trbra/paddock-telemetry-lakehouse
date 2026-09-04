from datetime import datetime, timezone

from fastapi import FastAPI, Depends, HTTPException
from pydantic import BaseModel
from sqlalchemy.orm import Session

from .database import Base, engine, get_db
from .models import Agent, AgentHeartbeat, IngestedEvent
from .producer import publish_event
from paddock_schemas.events import EventEnvelope

Base.metadata.create_all(bind=engine)


app = FastAPI(
    title="Paddock Telemetry Lakehouse API",
    version="0.2.0"
)


class RegistrationRequest(BaseModel):
    hostname: str
    machine_guid: str
    mac_addresses: list[str]
    local_ips: list[str]
    agent_version: str


class HeartbeatRequest(BaseModel):
    agent_id: str
    timestamp_utc: datetime
    agent_version: str
    acc_running: bool = False
    buffer_size: int = 0

class EventBatchRequest(BaseModel):
    events: list[EventEnvelope]

@app.get("/health")
def health():
    return {
        "status": "healthy",
        "timestamp_utc": datetime.now(timezone.utc)
    }


@app.post("/api/v1/agents/register")
def register_agent(
    request: RegistrationRequest,
    db: Session = Depends(get_db)
):
    now = datetime.now(timezone.utc)

    agent = (
        db.query(Agent)
        .filter(Agent.machine_guid == request.machine_guid)
        .first()
    )

    if agent is None:
        agent = Agent(
            agent_id=request.machine_guid,
            machine_guid=request.machine_guid,
            hostname=request.hostname,
            mac_addresses=request.mac_addresses,
            local_ips=request.local_ips,
            agent_version=request.agent_version,
            first_seen_utc=now,
            last_seen_utc=now
        )

        db.add(agent)

    else:
        agent.hostname = request.hostname
        agent.mac_addresses = request.mac_addresses
        agent.local_ips = request.local_ips
        agent.agent_version = request.agent_version
        agent.last_seen_utc = now

    db.commit()
    db.refresh(agent)

    return {
        "status": "registered",
        "agent_id": agent.agent_id,
        "sim_id": agent.sim_id,
        "display_name": agent.display_name,
        "config_version": 1,
        "config": {
            "heartbeat_interval_seconds": 15,

            "acc_shared_memory": {
                "enabled": True,
                "sample_rate_hz": 20
            },

            "motec": {
                "enabled": False
            },

            "results": {
                "enabled": False
            }
        }
    }


@app.post("/api/v1/agents/heartbeat")
def heartbeat(
    request: HeartbeatRequest,
    db: Session = Depends(get_db)
):
    agent = (
        db.query(Agent)
        .filter(Agent.agent_id == request.agent_id)
        .first()
    )

    if agent is None:
        raise HTTPException(
            status_code=404,
            detail="Agent is not registered"
        )

    heartbeat_row = AgentHeartbeat(
        agent_id=request.agent_id,
        timestamp_utc=request.timestamp_utc,
        agent_version=request.agent_version,
        acc_running=request.acc_running,
        buffer_size=request.buffer_size
    )

    db.add(heartbeat_row)

    agent.last_seen_utc = datetime.now(timezone.utc)
    agent.agent_version = request.agent_version

    db.commit()

    return {
        "status": "accepted"
    }


@app.get("/api/v1/agents")
def list_agents(db: Session = Depends(get_db)):
    agents = db.query(Agent).order_by(Agent.id).all()

    return [
        {
            "agent_id": agent.agent_id,
            "hostname": agent.hostname,
            "sim_id": agent.sim_id,
            "display_name": agent.display_name,
            "local_ips": agent.local_ips,
            "agent_version": agent.agent_version,
            "last_seen_utc": agent.last_seen_utc,
            "active": agent.active
        }
        for agent in agents
    ]

@app.post("/api/v1/events")
def receive_event(
    event: EventEnvelope,
    db: Session = Depends(get_db)
):
    existing = (
        db.query(IngestedEvent)
        .filter(IngestedEvent.event_id == event.event_id)
        .first()
    )

    if existing is not None:
        return {
            "status": "duplicate",
            "event_id": event.event_id
        }

    event_dict = event.model_dump(mode="json")

    publish_event(
        topic="telemetry.raw",
        event=event_dict
    )

    record = IngestedEvent(
        event_id=event.event_id,
        event_type=event.event_type,
        received_at_utc=datetime.now(timezone.utc)
    )

    db.add(record)
    db.commit()

    return {
        "status": "accepted",
        "event_id": event.event_id
    }

@app.post("/api/v1/events/batch")
def receive_event_batch(
    batch: EventBatchRequest,
    db: Session = Depends(get_db)
):
    accepted = []
    duplicates = []

    for event in batch.events:
        existing = (
            db.query(IngestedEvent)
            .filter(IngestedEvent.event_id == event.event_id)
            .first()
        )

        if existing is not None:
            duplicates.append(event.event_id)
            continue

        event_dict = event.model_dump(mode="json")

        publish_event(
            topic="telemetry.raw",
            event=event_dict
        )

        db.add(
            IngestedEvent(
                event_id=event.event_id,
                event_type=event.event_type.value,
                received_at_utc=datetime.now(timezone.utc)
            )
        )

        accepted.append(event.event_id)

    db.commit()

    return {
        "status": "accepted",
        "accepted_event_ids": accepted,
        "duplicate_event_ids": duplicates
    }
