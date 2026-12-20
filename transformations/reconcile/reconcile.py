import os
from datetime import datetime, timezone, timedelta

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
    candidate,
):
    score = 0

    # ---------------------------------
    # 1. Session type match: 50 points
    # ---------------------------------

    session_type_map = {
        "FP": 0,
        "Q": 1,
        "R": 2,
    }

    expected_type = session_type_map.get(
        result_session.get("session_type")
    )

    if (
        expected_type is not None
        and candidate.get("acc_session_type")
        == expected_type
    ):
        score += 50

    # ---------------------------------
    # 2. Time proximity: 35 points
    # ---------------------------------

    result_time = (
        result_session.get("session_time_utc")
        or result_session.get("captured_at_utc")
    )

    candidate_time = (
        candidate.get("ended_at_utc")
        or candidate.get("started_at_utc")
    )

    if result_time and candidate_time:
        time_diff_seconds = abs(
            (
                result_time
                - candidate_time
            ).total_seconds()
        )

        if time_diff_seconds <= 60:
            score += 35

        elif time_diff_seconds <= 300:
            score += 25

        elif time_diff_seconds <= 900:
            score += 15

        elif time_diff_seconds <= 1800:
            score += 5

    # ---------------------------------
    # 3. Lap-count match: 15 points
    # ---------------------------------

    result_laps = (
        result_session.get("lap_count")
    )

    candidate_laps = (
        candidate.get("total_laps")
    )

    if (
        result_laps is not None
        and candidate_laps is not None
    ):
        lap_difference = abs(
            result_laps - candidate_laps
        )

        if lap_difference == 0:
            score += 15

        elif lap_difference == 1:
            score += 10

        elif lap_difference <= 2:
            score += 5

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
                session_time_utc,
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
    if result_time is None:
        return []

    window_start = (
        result_time
        - timedelta(minutes=30)
    )

    window_end = (
        result_time
        + timedelta(minutes=30)
    )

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
                started_at_utc
                BETWEEN %s AND %s
            ORDER BY started_at_utc
            """,
            (
                window_start,
                window_end,
            ),
        )

        return cur.fetchall()


def reconcile_result(
    conn,
    result_session,
):
    result_time = (
        result_session.get(
            "session_time_utc"
        )
        or result_session.get(
            "captured_at_utc"
        )
    )

    candidates = fetch_candidate_sessions(
        conn,
        result_time,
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

    if best_score < 60:
        return None, best_score, "unmatched"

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
