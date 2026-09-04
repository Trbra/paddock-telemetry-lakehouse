from datetime import datetime
from sqlalchemy import String, DateTime, Boolean, Integer, JSON, ForeignKey
from sqlalchemy.orm import Mapped, mapped_column

from .database import Base


class Agent(Base):
    __tablename__ = "agents"

    id: Mapped[int] = mapped_column(primary_key=True)

    agent_id: Mapped[str] = mapped_column(
        String(100),
        unique=True,
        index=True
    )

    machine_guid: Mapped[str] = mapped_column(
        String(100),
        unique=True,
        index=True
    )

    hostname: Mapped[str] = mapped_column(String(100))

    sim_id: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True
    )

    display_name: Mapped[str | None] = mapped_column(
        String(100),
        nullable=True
    )

    mac_addresses: Mapped[list] = mapped_column(JSON)

    local_ips: Mapped[list] = mapped_column(JSON)

    agent_version: Mapped[str] = mapped_column(String(50))

    first_seen_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True))

    last_seen_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True))

    active: Mapped[bool] = mapped_column(
        Boolean,
        default=True
    )


class AgentHeartbeat(Base):
    __tablename__ = "agent_heartbeats"

    id: Mapped[int] = mapped_column(primary_key=True)

    agent_id: Mapped[str] = mapped_column(
        ForeignKey("agents.agent_id"),
        index=True
    )

    timestamp_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        index=True
    )

    agent_version: Mapped[str] = mapped_column(String(50))

    acc_running: Mapped[bool] = mapped_column(Boolean)

    buffer_size: Mapped[int] = mapped_column(Integer)

class IngestedEvent(Base):
    __tablename__ = "ingested_events"

    id: Mapped[int] = mapped_column(primary_key=True)

    event_id: Mapped[str] = mapped_column(
        String(100),
        unique=True,
        index=True
    )

    event_type: Mapped[str] = mapped_column(
        String(100),
        index=True
    )

    received_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        index=True
    )

class BronzeBatch(Base):
    __tablename__ = "bronze_batches"

    id: Mapped[int] = mapped_column(primary_key=True)

    batch_id: Mapped[str] = mapped_column(
        String(100),
        unique=True,
        index=True
    )

    object_path: Mapped[str] = mapped_column(
        String(500),
        unique=True
    )

    record_count: Mapped[int] = mapped_column(Integer)

    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        index=True
    )

    status: Mapped[str] = mapped_column(
        String(50),
        default="completed"
    )
