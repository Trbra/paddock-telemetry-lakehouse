import json
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path


DB_PATH = Path("agent_buffer.db")


def get_connection():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def initialize_buffer():
    with get_connection() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS outbound_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL UNIQUE,
                event_type TEXT NOT NULL,
                payload TEXT NOT NULL,
                created_at_utc TEXT NOT NULL,
                attempt_count INTEGER NOT NULL DEFAULT 0,
                delivered INTEGER NOT NULL DEFAULT 0
            )
        """)
        conn.commit()


def enqueue_event(
    event_type,
    payload,
    agent_id,
    source_system="agent",
    session_key=None
):
    event_id = str(uuid.uuid4())

    event = {
        "event_id": event_id,
        "schema_version": 1,
        "event_type": event_type,
        "source_system": source_system,
        "agent_id": agent_id,
        "captured_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "session_key": session_key,
        "payload": payload
    }

    with get_connection() as conn:
        conn.execute(
            """
            INSERT INTO outbound_events
            (
                event_id,
                event_type,
                payload,
                created_at_utc
            )
            VALUES (?, ?, ?, ?)
            """,
            (
                event_id,
                event_type,
                json.dumps(event),
                event["captured_at_utc"]
            )
        )

        conn.commit()

    return event_id


def get_pending_events(limit=100):
    with get_connection() as conn:
        rows = conn.execute(
            """
            SELECT *
            FROM outbound_events
            WHERE delivered = 0
            ORDER BY id
            LIMIT ?
            """,
            (limit,)
        ).fetchall()

    return rows


def mark_delivered(event_id):
    with get_connection() as conn:
        conn.execute(
            """
            UPDATE outbound_events
            SET delivered = 1
            WHERE event_id = ?
            """,
            (event_id,)
        )

        conn.commit()


def increment_attempt(event_id):
    with get_connection() as conn:
        conn.execute(
            """
            UPDATE outbound_events
            SET attempt_count = attempt_count + 1
            WHERE event_id = ?
            """,
            (event_id,)
        )

        conn.commit()
