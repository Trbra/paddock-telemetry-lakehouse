import json
import threading
import time
from datetime import datetime, timezone

import requests

from buffer import (
    initialize_buffer,
    enqueue_event,
    get_pending_events,
    mark_delivered,
    increment_attempt,
)

from identity import get_identity

from collectors.acc_shared_memory import ACCSharedMemory
from collectors.acc_session import ACCSessionTracker


with open("agent_config.json", "r") as f:
    bootstrap_config = json.load(f)


SERVER = bootstrap_config["server_url"]
VERSION = bootstrap_config["agent_version"]


def register():
    identity = get_identity()

    payload = {
        **identity,
        "agent_version": VERSION,
    }

    response = requests.post(
        f"{SERVER}/api/v1/agents/register",
        json=payload,
        timeout=10,
    )

    response.raise_for_status()

    return response.json()


def heartbeat(agent_id, acc_running=False):
    payload = {
        "agent_id": agent_id,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "agent_version": VERSION,
        "acc_running": acc_running,
        "buffer_size": len(get_pending_events(limit=1000)),
    }

    response = requests.post(
        f"{SERVER}/api/v1/agents/heartbeat",
        json=payload,
        timeout=10,
    )

    response.raise_for_status()


def flush_buffer():
    pending = get_pending_events(limit=100)

    if not pending:
        return

    events = [
        json.loads(row["payload"])
        for row in pending
    ]

    try:
        response = requests.post(
            f"{SERVER}/api/v1/events/batch",
            json={"events": events},
            timeout=15,
        )

        response.raise_for_status()

        result = response.json()

        completed_ids = (
            result.get("accepted_event_ids", [])
            + result.get("duplicate_event_ids", [])
        )

        for event_id in completed_ids:
            mark_delivered(event_id)

        print(
            f"Delivered batch: "
            f"{len(completed_ids)}/{len(events)} events"
        )

    except Exception as exc:
        for row in pending:
            increment_attempt(row["event_id"])

        print(
            f"Batch delivery failed "
            f"({len(events)} events): {exc}"
        )


def acc_telemetry_worker(agent_id, config):
    acc_config = config.get("acc_shared_memory", {})

    if not acc_config.get("enabled", False):
        print("ACC telemetry disabled by server")
        return

    sample_rate = acc_config.get(
        "sample_rate_hz",
        20,
    )

    interval = 1.0 / sample_rate

    print(
        f"ACC telemetry worker started "
        f"at {sample_rate} Hz"
    )

    acc = ACCSharedMemory()
    tracker = ACCSessionTracker()

    while True:

        # ACC is not currently connected
        if acc.physics is None:
            if not acc.connect():
                time.sleep(2)
                continue

            print("ACC shared memory connected")

        try:
            physics = acc.read_physics()
            graphics = acc.read_graphics()

            # Process ACC state/session/lap transitions exactly once
            session_events = tracker.process(graphics)

            for event in session_events:
                enqueue_event(
                    event_type=event["event_type"],
                    source_system="acc",
                    agent_id=agent_id,
                    session_key=event["session_key"],
                    payload=event["payload"],
                )

                if event["event_type"] == "session.started":
                    print(
                        f"ACC session started: "
                        f"{event['session_key']}"
                    )

                elif event["event_type"] == "session.ended":
                    print(
                        f"ACC session ended: "
                        f"{event['payload']['reason']}"
                    )

                elif event["event_type"] == "telemetry.lap_completed":
                    print(
                        f"Lap completed: "
                        f"{event['payload']['lap_number']} "
                        f"({event['payload']['lap_time_ms']} ms)"
                    )

            # Only store telemetry while ACC is in a logical live session
            if tracker.active:
                telemetry = {
                    **physics,

                    "completed_laps":
                        graphics["completed_laps"],

                    "current_lap_time_ms":
                        graphics["current_lap_time_ms"],

                    "last_lap_time_ms":
                        graphics["last_lap_time_ms"],

                    "best_lap_time_ms":
                        graphics["best_lap_time_ms"],

                    "position":
                        graphics["position"],

                    "sector":
                        graphics["sector"],

                    "is_in_pit":
                        graphics["is_in_pit"],

                    "session_time_left":
                        graphics["session_time_left"],

                    "distance_traveled":
                        graphics["distance_traveled"],

                    "acc_status":
                        graphics["status"],

                    "acc_session_type":
                        graphics["session"],
                }

                enqueue_event(
                    event_type="telemetry.sample",
                    source_system="acc",
                    agent_id=agent_id,
                    session_key=tracker.session_key,
                    payload=telemetry,
                )

            time.sleep(interval)

        except Exception as exc:
            print(
                f"ACC telemetry unavailable: {exc}"
            )

            # Close the logical session if ACC disappears unexpectedly
            session_event = tracker.end_session(
                reason="shared_memory_disconnected"
            )

            if session_event:
                enqueue_event(
                    event_type=session_event["event_type"],
                    source_system="acc",
                    agent_id=agent_id,
                    session_key=session_event["session_key"],
                    payload=session_event["payload"],
                )

                print(
                    "ACC session ended: "
                    "shared_memory_disconnected"
                )

            acc.close()

            time.sleep(2)

def delivery_worker():
    print("Event delivery worker started")

    flush_interval = 1.0
    batch_size = 100

    while True:
        try:
            pending = get_pending_events(limit=batch_size)

            if not pending:
                time.sleep(0.25)
                continue

            # If we have a full batch, send immediately.
            if len(pending) >= batch_size:
                flush_buffer()
                continue

            # Otherwise give telemetry a moment to accumulate.
            time.sleep(flush_interval)

            flush_buffer()

        except Exception as exc:
            print(f"Delivery worker error: {exc}")
            time.sleep(5)


def main():
    print("Paddock Data Agent starting...")

    initialize_buffer()

    registration = register()

    agent_id = registration["agent_id"]
    config = registration["config"]

    print(f"Registered as: {agent_id}")
    print(f"Server config: {config}")

    telemetry_thread = threading.Thread(
        target=acc_telemetry_worker,
        args=(agent_id, config),
        daemon=True,
    )

    telemetry_thread.start()

    delivery_thread = threading.Thread(
        target=delivery_worker,
        daemon=True,
    )

    delivery_thread.start()

    heartbeat_interval = config[
        "heartbeat_interval_seconds"
    ]

    while True:
        try:
            heartbeat(agent_id)
            print("Heartbeat sent")

        except Exception as exc:
            print(f"Heartbeat failed: {exc}")

        time.sleep(heartbeat_interval)


if __name__ == "__main__":
    main()
