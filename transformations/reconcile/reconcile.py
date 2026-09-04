import os
from datetime import datetime, timezone

import psycopg


DATABASE_URL = os.environ["DATABASE_URL"]


SESSION_TYPE_MAP = {
    "FP": 0,
    "Q": 1,
    "R": 2,
}


def session_type_matches(
    result_type,
    telemetry_type,
):
    expected = SESSION_TYPE_MAP.get(
        result_type
    )

    if expected is None:
        return False

    return expected == telemetry_type


def calculate_score(
    result_session,
    telemetry_session,
):
    score = 0.0

    # Session type match
    if session_type_matches(
        result_session["session_type"],
        telemetry_session["acc_session_type"],
    ):
        score += 50.0

    # Result file should generally arrive after
    # the live session started.
    result_time = result_session[
        "captured_at_utc"
    ]

    start_time = telemetry_session[
        "started_at_utc"
    ]

    end_time = telemetry_session[
        "ended_at_utc"
    ]

    if result_time and start_time:
        if end_time:
            delta = abs(
                (
                    result_time
                    - end_time
                ).total_seconds()
            )
        else:
            delta = abs(
                (
                    result_time
                    - start_time
                ).total_seconds()
            )

        # Strong time match
        if delta <= 120:
            score += 35.0

        elif delta <= 300:
            score += 25.0

        elif delta <= 900:
            score += 10.0

    # Lap-count similarity
    result_laps = (
        result_session["lap_count"]
        or 0
    )

    telemetry_laps = (
        telemetry_session["total_laps"]
        or 0
    )

    if result_laps > 0 and telemetry_laps > 0:
        difference = abs(
            result_laps
            - telemetry_laps
        )

        if difference == 0:
            score += 15.0

        elif difference <= 1:
            score += 10.0

        elif difference <= 3:
            score += 5.0

    return score


def fetch_unmatched_results(conn):
    with conn.cursor(
        row_factory=psycopg.rows.dict_row
    ) as cur:

        cur.execute(
            """
            SELECT
                result_session_id,
                session_type,
                captured_at_utc,
                lap_count
            FROM result_session
            WHERE telemetry_session_key IS NULL
            ORDER BY captured_at_utc
            """
        )

        return cur.fetchall()


def fetch_candidate_sessions(
    conn,
    result_time,
):
    with conn.cursor(
        row_factory=psycopg.rows.dict_row
    ) as cur:

        cur.execute(
            """
            SELECT
                session_key,
                acc_session_type,
                started_at_utc,
                ended_at_utc,
                total_laps
            FROM fact_session
            WHERE
                started_at_utc BETWEEN
                    %s - INTERVAL '30 minutes'
                    AND
                    %s + INTERVAL '30 minutes'
            ORDER BY started_at_utc
            """,
            (
                result_time,
                result_time,
            ),
        )

        return cur.fetchall()


def reconcile_result(
    conn,
    result_session,
):
    candidates = fetch_candidate_sessions(
        conn,
        result_session[
            "captured_at_utc"
        ],
    )

    scored = []

    for candidate in candidates:
        score = calculate_score(
            result_session,
            candidate,
        )

        scored.append(
            (
                score,
                candidate,
            )
        )

    scored.sort(
        key=lambda x: x[0],
        reverse=True,
    )

    if not scored:
        return None, 0.0, "unmatched"

    best_score, best = scored[0]

    # Require a reasonably strong match.
    if best_score < 60:
        return None, best_score, "unmatched"

    # If two candidates are almost equally good,
    # don't guess.
    if len(scored) > 1:
        second_score = scored[1][0]

        if (
            best_score
            - second_score
        ) < 10:
            return (
                None,
                best_score,
                "ambiguous",
            )

    return (
        best["session_key"],
        best_score,
        "matched",
    )


def main():
    print(
        "Session reconciliation starting..."
    )

    with psycopg.connect(
        DATABASE_URL
    ) as conn:

        results = fetch_unmatched_results(
            conn
        )

        print(
            f"Unmatched result sessions: "
            f"{len(results)}"
        )

        matched = 0
        ambiguous = 0
        unmatched = 0

        for result in results:

            (
                session_key,
                score,
                status,
            ) = reconcile_result(
                conn,
                result,
            )

            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE result_session
                    SET
                        telemetry_session_key = %s,
                        reconciliation_status = %s,
                        reconciliation_score = %s,
                        reconciled_at_utc = %s
                    WHERE result_session_id = %s
                    """,
                    (
                        session_key,
                        status,
                        score,
                        datetime.now(
                            timezone.utc
                        ),
                        result[
                            "result_session_id"
                        ],
                    ),
                )

            if status == "matched":
                matched += 1

            elif status == "ambiguous":
                ambiguous += 1

            else:
                unmatched += 1

        conn.commit()

    print(
        f"Matched: {matched}"
    )

    print(
        f"Ambiguous: {ambiguous}"
    )

    print(
        f"Unmatched: {unmatched}"
    )

    print(
        "Session reconciliation complete"
    )


if __name__ == "__main__":
    main()
