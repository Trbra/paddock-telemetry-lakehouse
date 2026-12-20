import io
import os

import polars as pl
import psycopg
from minio import Minio
import json
import uuid
from datetime import datetime, timezone

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "minio:9000")
MINIO_ACCESS_KEY = os.environ["MINIO_ACCESS_KEY"]
MINIO_SECRET_KEY = os.environ["MINIO_SECRET_KEY"]

DATABASE_URL = os.environ["DATABASE_URL"]

SILVER_BUCKET = "silver"

CHECKPOINT_OBJECT = "warehouse_load/processed_files.json"


client = Minio(
    MINIO_ENDPOINT,
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=False,
)

def load_result_laps(
    conn,
    result_laps,
):
    if result_laps.is_empty():
        return

    for row in result_laps.iter_rows(
        named=True
    ):
        result_session_id = row.get(
            "result_session_id"
        )

        player_id = row.get(
            "player_id"
        )

        driver_name = row.get(
            "driver_name"
        )

        if not result_session_id:
            continue

        driver_key = get_or_create_driver(
            conn,
            player_id,
            driver_name,
        )

        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO fact_result_lap (
                    result_session_id,
                    car_id,
                    driver_key,
                    lap_number,
                    lap_time_ms,
                    is_valid_for_best,
                    sector_1_ms,
                    sector_2_ms,
                    sector_3_ms
                )
                VALUES (
                    %s, %s, %s, %s, %s,
                    %s, %s, %s, %s
                )
                ON CONFLICT (
                    result_session_id,
                    car_id,
                    lap_number
                )
                DO UPDATE SET
                    driver_key =
                        EXCLUDED.driver_key,
                    lap_time_ms =
                        EXCLUDED.lap_time_ms,
                    is_valid_for_best =
                        EXCLUDED.is_valid_for_best,
                    sector_1_ms =
                        EXCLUDED.sector_1_ms,
                    sector_2_ms =
                        EXCLUDED.sector_2_ms,
                    sector_3_ms =
                        EXCLUDED.sector_3_ms
                """,
                (
                    result_session_id,
                    row.get("car_id"),
                    driver_key,
                    row.get("lap_number"),
                    row.get("lap_time_ms"),
                    row.get(
                        "is_valid_for_best"
                    ),
                    row.get("sector_1_ms"),
                    row.get("sector_2_ms"),
                    row.get("sector_3_ms"),
                ),
            )

def get_or_create_track(
    conn,
    track_external_id,
):
    if not track_external_id:
        return None

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO dim_track (
                track_external_id,
                track_name
            )
            VALUES (%s, %s)
            ON CONFLICT (track_external_id)
            DO UPDATE SET
                track_name = EXCLUDED.track_name
            RETURNING track_key
            """,
            (
                track_external_id,
                track_external_id,
            ),
        )

        return cur.fetchone()[0]

def normalize_driver_name(name):
    if not name:
        return None

    return " ".join(
        name.strip().lower().split()
    )


def get_or_create_driver(
    conn,
    player_id,
    driver_name,
):
    normalized_name = normalize_driver_name(
        driver_name
    )

    if not normalized_name:
        return None

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO dim_driver (
                driver_external_id,
                driver_name,
                source_player_id
            )
            VALUES (%s, %s, %s)
            ON CONFLICT (driver_external_id)
            DO UPDATE SET
                driver_name = EXCLUDED.driver_name,
                source_player_id =
                    EXCLUDED.source_player_id
            RETURNING driver_key
            """,
            (
                normalized_name,
                driver_name.strip(),
                player_id,
            ),
        )

        return cur.fetchone()[0]

def get_or_create_car(
    conn,
    car_model,
    car_group=None,
):
    if car_model is None:
        return None

    external_id = str(car_model)

    car_name = (
        f"{car_group} model {car_model}"
        if car_group
        else f"ACC model {car_model}"
    )

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO dim_car (
                car_external_id,
                car_name
            )
            VALUES (%s, %s)
            ON CONFLICT (car_external_id)
            DO UPDATE SET
                car_name = EXCLUDED.car_name
            RETURNING car_key
            """,
            (
                external_id,
                car_name,
            ),
        )

        return cur.fetchone()[0]

def load_result_sessions(
    conn,
    result_sessions,
):
    if result_sessions.is_empty():
        return

    for row in result_sessions.iter_rows(
        named=True
    ):
        result_session_id = row.get(
            "result_session_id"
        )

        if not result_session_id:
            continue

        track_key = get_or_create_track(
            conn,
            row.get("track_name"),
        )

        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO result_session (
                    result_session_id,
                    track_key,
                    session_type,
                    session_index,
                    race_weekend_index,
                    server_name,
                    best_lap_ms,
                    is_wet_session,
                    entry_count,
                    lap_count,
                    source_filename,
                    captured_at_utc,
                    session_time_utc
                )
                VALUES (
                    %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s, %s
                )
                ON CONFLICT (result_session_id)
                DO UPDATE SET
                    track_key = EXCLUDED.track_key,
                    session_type = EXCLUDED.session_type,
                    best_lap_ms = EXCLUDED.best_lap_ms,
                    is_wet_session = EXCLUDED.is_wet_session,
                    entry_count = EXCLUDED.entry_count,
                    lap_count = EXCLUDED.lap_count,
                    session_time_utc = EXCLUDED.session_time_utc
                """,
                (
                    result_session_id,
                    track_key,
                    row.get("session_type"),
                    row.get("session_index"),
                    row.get(
                        "race_weekend_index"
                    ),
                    row.get("server_name"),
                    row.get("best_lap_ms"),
                    row.get("is_wet_session"),
                    row.get("entry_count"),
                    row.get("lap_count"),
                    row.get("filename"),
                    row.get("captured_at_utc"),
                    row.get("session_time_utc"),
                ),
            )

def load_results(
    conn,
    result_entries,
    result_drivers,
    result_sessions,
):
    if (
        result_entries.is_empty()
        or result_drivers.is_empty()
    ):
        return

    session_lookup = {}

    for row in result_sessions.iter_rows(
        named=True
    ):
        session_lookup[
            row["result_session_id"]
        ] = row

    driver_lookup = {}

    for row in result_drivers.iter_rows(
        named=True
    ):
        driver_lookup[
            (
                row["result_session_id"],
                row["entry_id"],
            )
        ] = row

    for entry in result_entries.iter_rows(
        named=True
    ):
        result_session_id = entry.get(
            "result_session_id"
        )

        entry_id = entry.get(
            "entry_id"
        )

        driver = driver_lookup.get(
            (
                result_session_id,
                entry_id,
            )
        )

        if not driver:
            continue

        session = session_lookup.get(
            result_session_id,
            {}
        )

        driver_key = get_or_create_driver(
            conn,
            driver.get("player_id"),
            driver.get("driver_name"),
        )

        track_key = get_or_create_track(
            conn,
            session.get("track_name"),
        )

        car_key = get_or_create_car(
            conn,
            entry.get("car_model"),
            entry.get("car_group"),
        )

        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO fact_result (
                    result_session_id,
                    driver_key,
                    track_key,
                    car_key,
                    finishing_position,
                    race_number,
                    lap_count,
                    best_lap_ms,
                    total_time_ms,
                    is_wet_session,
                    session_type,
                    source_filename
                )
                VALUES (
                    %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s
                )
                ON CONFLICT (
                    result_session_id,
                    driver_key,
                    car_key
                )
                DO UPDATE SET
                    finishing_position =
                        EXCLUDED.finishing_position,
                    lap_count =
                        EXCLUDED.lap_count,
                    best_lap_ms =
                        EXCLUDED.best_lap_ms,
                    total_time_ms =
                        EXCLUDED.total_time_ms
                """,
                (
                    result_session_id,
                    driver_key,
                    track_key,
                    car_key,
                    entry.get(
                        "finishing_position"
                    ),
                    entry.get("race_number"),
                    entry.get("lap_count"),
                    entry.get("best_lap_ms"),
                    entry.get("total_time_ms"),
                    session.get(
                        "is_wet_session"
                    ),
                    session.get(
                        "session_type"
                    ),
                    session.get(
                        "filename"
                    ),
                ),
            )

def load_checkpoint():
    try:
        response = client.get_object(
            SILVER_BUCKET,
            CHECKPOINT_OBJECT,
        )

        try:
            data = response.read()
        finally:
            response.close()
            response.release_conn()

        return set(json.loads(data))

    except Exception:
        return set()


def save_checkpoint(processed_files):
    data = json.dumps(
        sorted(processed_files),
        indent=2,
    ).encode("utf-8")

    client.put_object(
        SILVER_BUCKET,
        CHECKPOINT_OBJECT,
        io.BytesIO(data),
        length=len(data),
        content_type="application/json",
    )

def list_dataset_files(dataset):
    return [
        obj.object_name
        for obj in client.list_objects(
            SILVER_BUCKET,
            prefix=f"{dataset}/",
            recursive=True,
        )
        if obj.object_name.endswith(".parquet")
    ]


def read_dataset(dataset, processed_files):
    files = [
        f
        for f in list_dataset_files(dataset)
        if f not in processed_files
    ]

    frames = []

    for object_name in files:
        response = client.get_object(
            SILVER_BUCKET,
            object_name,
        )

        try:
            data = response.read()
        finally:
            response.close()
            response.release_conn()

        frames.append(
            pl.read_parquet(
                io.BytesIO(data)
            )
        )

    if not frames:
        return pl.DataFrame(), []

    return (
        pl.concat(
            frames,
            how="diagonal_relaxed",
        ),
        files,
    )

def start_pipeline_run(conn, run_id):
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO pipeline_run (
                run_id,
                pipeline_name,
                started_at_utc,
                status
            )
            VALUES (%s, %s, %s, %s)
            """,
            (
                run_id,
                "silver_to_warehouse",
                datetime.now(timezone.utc),
                "running",
            ),
        )

def complete_pipeline_run(
    conn,
    run_id,
    records_read,
    records_written,
):
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE pipeline_run
            SET
                ended_at_utc = %s,
                status = %s,
                records_read = %s,
                records_written = %s
            WHERE run_id = %s
            """,
            (
                datetime.now(timezone.utc),
                "completed",
                records_read,
                records_written,
                run_id,
            ),
        )

def fail_pipeline_run(
    conn,
    run_id,
    error_message,
):
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE pipeline_run
            SET
                ended_at_utc = %s,
                status = %s,
                error_message = %s
            WHERE run_id = %s
            """,
            (
                datetime.now(timezone.utc),
                "failed",
                str(error_message),
                run_id,
            ),
        )

def write_quality_result(
    conn,
    run_id,
    dataset_name,
    total_records,
    valid_records,
    invalid_records,
):
    quality_rate = (
        valid_records / total_records * 100
        if total_records
        else 100
    )

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO fact_data_quality (
                dataset_name,
                run_id,
                total_records,
                valid_records,
                invalid_records,
                quality_rate
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (
                dataset_name,
                run_id,
                total_records,
                valid_records,
                invalid_records,
                quality_rate,
            ),
        )

def get_or_create_simulator(
    conn,
    agent_id,
):
    with conn.cursor() as cur:

        cur.execute(
            """
            INSERT INTO dim_simulator (
                agent_id
            )
            VALUES (%s)
            ON CONFLICT (agent_id)
            DO UPDATE SET
                active = TRUE
            RETURNING simulator_key
            """,
            (agent_id,),
        )

        return cur.fetchone()[0]


def load_sessions(conn, sessions):
    if sessions.is_empty():
        return

    for row in sessions.iter_rows(
        named=True
    ):
        session_key = row.get(
            "session_key"
        )

        agent_id = row.get(
            "agent_id"
        )

        if not session_key or not agent_id:
            continue

        simulator_key = (
            get_or_create_simulator(
                conn,
                agent_id,
            )
        )

        event_type = row.get(
            "event_type"
        )

        if event_type == "session.started":

            cur = conn.cursor()

            cur.execute(
                """
                INSERT INTO fact_session (
                    session_key,
                    simulator_key,
                    source_system,
                    acc_session_type,
                    started_at_utc
                )
                VALUES (
                    %s, %s, %s, %s, %s
                )
                ON CONFLICT (session_key)
                DO UPDATE SET
                    simulator_key =
                        EXCLUDED.simulator_key,
                    acc_session_type =
                        EXCLUDED.acc_session_type,
                    started_at_utc =
                        EXCLUDED.started_at_utc,
                    updated_at_utc = NOW()
                """,
                (
                    session_key,
                    simulator_key,
                    row.get("source_system"),
                    row.get("acc_session_type"),
                    row.get("captured_at_utc"),
                ),
            )

            cur.close()

        elif event_type == "session.ended":

            cur = conn.cursor()

            cur.execute(
                """
                UPDATE fact_session
                SET
                    ended_at_utc = %s,
                    end_reason = %s,
                    updated_at_utc = NOW()
                WHERE session_key = %s
                """,
                (
                    row.get("captured_at_utc"),
                    row.get("end_reason"),
                    session_key,
                ),
            )

            cur.close()


def load_laps(conn, laps):
    if laps.is_empty():
        return

    for row in laps.iter_rows(
        named=True
    ):
        session_key = row.get(
            "session_key"
        )

        if not session_key:
            continue

        with conn.cursor() as cur:

            cur.execute(
                """
                INSERT INTO fact_lap (
                    session_key,
                    lap_number,
                    lap_time_ms,
                    best_lap_time_ms,
                    position,
                    completed_at_utc
                )
                VALUES (
                    %s, %s, %s, %s, %s, %s
                )
                ON CONFLICT (
                    session_key,
                    lap_number
                )
                DO UPDATE SET
                    lap_time_ms =
                        EXCLUDED.lap_time_ms,
                    best_lap_time_ms =
                        EXCLUDED.best_lap_time_ms,
                    position =
                        EXCLUDED.position,
                    completed_at_utc =
                        EXCLUDED.completed_at_utc
                """,
                (
                    session_key,
                    row.get("lap_number"),
                    row.get("lap_time_ms"),
                    row.get("best_lap_time_ms"),
                    row.get("position"),
                    row.get("captured_at_utc"),
                ),
            )


def update_session_lap_counts(conn):
    with conn.cursor() as cur:

        cur.execute(
            """
            UPDATE fact_session s
            SET total_laps = COALESCE(
                (
                    SELECT COUNT(*)
                    FROM fact_lap l
                    WHERE l.session_key =
                        s.session_key
                ),
                0
            )
            """
        )


def main():
    print("Warehouse load starting...")

    run_id = str(uuid.uuid4())

    processed_files = load_checkpoint()

    sessions, session_files = read_dataset(
        "sessions",
        processed_files,
    )

    laps, lap_files = read_dataset(
        "laps",
        processed_files,
    )

    result_sessions, result_session_files = (
        read_dataset(
            "result_sessions",
            processed_files,
        )
    )

    result_entries, result_entry_files = (
        read_dataset(
            "result_entries",
            processed_files,
        )
    )

    result_drivers, result_driver_files = (
        read_dataset(
            "result_drivers",
            processed_files,
        )
    )

    result_laps, result_lap_files = (
        read_dataset(
            "result_laps",
            processed_files,
        )
    )

    files_processed = set(
        session_files
        + lap_files
        + result_session_files
        + result_entry_files
        + result_driver_files
        + result_lap_files
    )

    if not files_processed:
        print("No new Silver files to process")
        return

    records_read = (
        sessions.height
        + laps.height
        + result_sessions.height
        + result_entries.height
        + result_drivers.height
        + result_laps.height
    )

    print(
        f"Sessions read: {sessions.height}"
    )

    print(
        f"Laps read: {laps.height}"
    )

    with psycopg.connect(
        DATABASE_URL
    ) as conn:

        try:
            start_pipeline_run(
                conn,
                run_id,
            )

            load_sessions(
                conn,
                sessions,
            )

            load_laps(
                conn,
                laps,
            )

            load_result_sessions(
                conn,
                result_sessions,
            )

            load_results(
                conn,
                result_entries,
                result_drivers,
                result_sessions,
            )

            load_result_laps(
                conn,
                result_laps,
            )

            update_session_lap_counts(
                conn
            )

            records_written = records_read

            write_quality_result(
                conn,
                run_id,
                "warehouse_sessions",
                sessions.height,
                sessions.height,
                0,
            )

            write_quality_result(
                conn,
                run_id,
                "warehouse_laps",
                laps.height,
                laps.height,
                0,
            )

            complete_pipeline_run(
                conn,
                run_id,
                records_read,
                records_written,
            )

            conn.commit()

        except Exception as exc:
            # Clear the failed transaction first.
            conn.rollback()

            # Record the failure in a new transaction.
            fail_pipeline_run(
                conn,
                run_id,
                exc,
            )

            conn.commit()

            raise

    processed_files.update(
        files_processed
    )

    save_checkpoint(
        processed_files
    )

    print(
        f"Checkpoint updated: "
        f"{len(files_processed)} Silver files processed"
    )

    print("Warehouse load complete")

if __name__ == "__main__":
    main()
