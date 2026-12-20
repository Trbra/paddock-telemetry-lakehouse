import uuid
from datetime import datetime, timezone


class ACCSessionTracker:
    def __init__(self):
        self.session_key = None
        self.previous_completed_laps = None
        self.previous_status = None
        self.previous_session_type = None
        self.active = False

    def start_session(self, graphics):
        self.session_key = str(uuid.uuid4())
        self.previous_completed_laps = graphics["completed_laps"]
        self.previous_status = graphics["status"]
        self.previous_session_type = graphics["session"]
        self.active = True

        return {
            "event_type": "session.started",
            "session_key": self.session_key,
            "payload": {
                "started_at_utc": datetime.now(
                    timezone.utc
                ).isoformat(),
                "acc_status": graphics["status"],
                "acc_session_type": graphics["session"],
            },
        }

    def end_session(self, reason="status_change"):
        if not self.active:
            return None

        event = {
            "event_type": "session.ended",
            "session_key": self.session_key,
            "payload": {
                "ended_at_utc": datetime.now(
                    timezone.utc
                ).isoformat(),
                "reason": reason,
            },
        }

        self.active = False
        self.session_key = None
        self.previous_completed_laps = None
        self.previous_status = None
        self.previous_session_type = None

        return event

    def process(self, graphics):
        events = []

        status = graphics["status"]
        session_type = graphics["session"]
        completed_laps = graphics["completed_laps"]

        # ACC status 2 is normally "live"
        is_live = status == 2

        if not self.active and is_live:
            events.append(
                self.start_session(graphics)
            )

            return events

        if self.active and not is_live:
            events.append(
                self.end_session("left_live_state")
            )

            return events

        if (
            self.active
            and self.previous_session_type is not None
            and session_type != self.previous_session_type
        ):
            events.append(
                self.end_session("session_type_changed")
            )

            if is_live:
                events.append(
                    self.start_session(graphics)
                )

            return events

        if self.active:
            if (
                self.previous_completed_laps is not None
                and completed_laps > self.previous_completed_laps
            ):
                events.append({
                    "event_type": "telemetry.lap_completed",
                    "session_key": self.session_key,
                    "payload": {
                        "lap_number": completed_laps,
                        "lap_time_ms": graphics[
                            "last_lap_time_ms"
                        ],
                        "best_lap_time_ms": graphics[
                            "best_lap_time_ms"
                        ],
                        "position": graphics["position"],
                        "sector": graphics["sector"],
                    },
                })

            self.previous_completed_laps = completed_laps
            self.previous_status = status
            self.previous_session_type = session_type

        return events
