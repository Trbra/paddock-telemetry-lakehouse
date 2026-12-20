import os

import psycopg
from psycopg.rows import dict_row


DATABASE_URL = os.environ["DATABASE_URL"]


def create_gold_tables(conn):
    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE SCHEMA IF NOT EXISTS gold;

            CREATE TABLE IF NOT EXISTS gold.driver_session_performance (
                result_session_id TEXT NOT NULL,
                telemetry_session_key UUID,
                driver_key BIGINT NOT NULL,
                track_key BIGINT,
                session_type TEXT,

                total_laps INTEGER,
                valid_laps INTEGER,
                invalid_laps INTEGER,

                best_lap_ms INTEGER,
                average_lap_ms DOUBLE PRECISION,
                median_lap_ms DOUBLE PRECISION,
                lap_time_stddev_ms DOUBLE PRECISION,

                consistency_pct DOUBLE PRECISION,

                first_valid_lap_ms INTEGER,
                last_valid_lap_ms INTEGER,
                improvement_ms INTEGER,

                calculated_at_utc TIMESTAMPTZ
                    NOT NULL DEFAULT NOW(),

                PRIMARY KEY (
                    result_session_id,
                    driver_key
                )
            );
            """
        )

    conn.commit()


def refresh_driver_session_performance(conn):
    with conn.cursor() as cur:

        cur.execute(
            """
            TRUNCATE TABLE
                gold.driver_session_performance;
            """
        )

        cur.execute(
            """
            INSERT INTO gold.driver_session_performance (
                result_session_id,
                telemetry_session_key,
                driver_key,
                track_key,
                session_type,

                total_laps,
                valid_laps,
                invalid_laps,

                best_lap_ms,
                average_lap_ms,
                median_lap_ms,
                lap_time_stddev_ms,

                consistency_pct,

                first_valid_lap_ms,
                last_valid_lap_ms,
                improvement_ms
            )

            SELECT
                rs.result_session_id,
                rs.telemetry_session_key::uuid,
                rl.driver_key,
                rs.track_key,
                rs.session_type,

                COUNT(rl.result_lap_key)::INTEGER,

                COUNT(*) FILTER (
                    WHERE rl.is_valid_for_best = TRUE
                )::INTEGER,

                COUNT(*) FILTER (
                    WHERE rl.is_valid_for_best = FALSE
                )::INTEGER,

                MIN(rl.lap_time_ms) FILTER (
                    WHERE rl.is_valid_for_best = TRUE
                )::INTEGER,

                AVG(rl.lap_time_ms) FILTER (
                    WHERE rl.is_valid_for_best = TRUE
                ),

                PERCENTILE_CONT(0.5)
                    WITHIN GROUP (
                        ORDER BY rl.lap_time_ms
                    )
                    FILTER (
                        WHERE rl.is_valid_for_best = TRUE
                    ),

                STDDEV_POP(rl.lap_time_ms) FILTER (
                    WHERE rl.is_valid_for_best = TRUE
                ),

                CASE
                    WHEN AVG(rl.lap_time_ms) FILTER (
                        WHERE rl.is_valid_for_best = TRUE
                    ) > 0
                    THEN (
                        100.0
                        -
                        (
                            STDDEV_POP(rl.lap_time_ms)
                            FILTER (
                                WHERE rl.is_valid_for_best = TRUE
                            )
                            /
                            AVG(rl.lap_time_ms)
                            FILTER (
                                WHERE rl.is_valid_for_best = TRUE
                            )
                            * 100.0
                        )
                    )
                    ELSE NULL
                END,

                (
                    ARRAY_AGG(
                        rl.lap_time_ms
                        ORDER BY rl.lap_number
                    )
                    FILTER (
                        WHERE rl.is_valid_for_best = TRUE
                    )
                )[1]::INTEGER,

                (
                    ARRAY_AGG(
                        rl.lap_time_ms
                        ORDER BY rl.lap_number DESC
                    )
                    FILTER (
                        WHERE rl.is_valid_for_best = TRUE
                    )
                )[1]::INTEGER,

                (
                    (
                        ARRAY_AGG(
                            rl.lap_time_ms
                            ORDER BY rl.lap_number
                        )
                        FILTER (
                            WHERE rl.is_valid_for_best = TRUE
                        )
                    )[1]
                    -
                    (
                        ARRAY_AGG(
                            rl.lap_time_ms
                            ORDER BY rl.lap_number DESC
                        )
                        FILTER (
                            WHERE rl.is_valid_for_best = TRUE
                        )
                    )[1]
                )::INTEGER

            FROM result_session rs

            JOIN fact_result_lap rl
                ON rl.result_session_id =
                   rs.result_session_id

            WHERE
                rs.telemetry_session_key IS NOT NULL
                AND rl.driver_key IS NOT NULL

            GROUP BY
                rs.result_session_id,
                rs.telemetry_session_key,
                rl.driver_key,
                rs.track_key,
                rs.session_type;
            """
        )

    conn.commit()


def main():
    print("Gold transformation starting...")

    with psycopg.connect(
        DATABASE_URL,
        row_factory=dict_row,
    ) as conn:

        create_gold_tables(conn)

        refresh_driver_session_performance(conn)

        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*) AS count
                FROM gold.driver_session_performance
                """
            )

            count = cur.fetchone()["count"]

        print(
            f"Driver-session performance rows: {count}"
        )

    print("Gold transformation complete")


if __name__ == "__main__":
    main()
