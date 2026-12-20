import io
import json
import os
import uuid
from datetime import datetime, timezone

import polars as pl
from minio import Minio
from zoneinfo import ZoneInfo


MINIO_ENDPOINT = os.getenv(
    "MINIO_ENDPOINT",
    "minio:9000",
)

MINIO_ACCESS_KEY = os.environ[
    "MINIO_ACCESS_KEY"
]

MINIO_SECRET_KEY = os.environ[
    "MINIO_SECRET_KEY"
]

BRONZE_BUCKET = "bronze"
SILVER_BUCKET = "silver"

CHECKPOINT_OBJECT = (
    "results_transform/"
    "processed_files.json"
)


client = Minio(
    MINIO_ENDPOINT,
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=False,
)

def parse_result_filename_time(filename):
    try:
        timestamp = filename.split("_FP")[0]
        timestamp = timestamp.split("_Q")[0]
        timestamp = timestamp.split("_R")[0]

        local_dt = datetime.strptime(
            timestamp,
            "%y%m%d_%H%M%S",
        )

        local_dt = local_dt.replace(
            tzinfo=ZoneInfo("America/Toronto")
        )

        return local_dt.astimezone(
            timezone.utc
        )

    except Exception:
        return None

def load_checkpoint():
    try:
        response = client.get_object(
            SILVER_BUCKET,
            CHECKPOINT_OBJECT,
        )

        try:
            return set(
                json.loads(response.read())
            )

        finally:
            response.close()
            response.release_conn()

    except Exception:
        return set()


def save_checkpoint(files):
    data = json.dumps(
        sorted(files),
        indent=2,
    ).encode("utf-8")

    client.put_object(
        SILVER_BUCKET,
        CHECKPOINT_OBJECT,
        io.BytesIO(data),
        len(data),
        content_type="application/json",
    )


def list_result_files():
    return [
        obj.object_name
        for obj in client.list_objects(
            BRONZE_BUCKET,
            prefix=(
                "events/"
                "source_system=results/"
            ),
            recursive=True,
        )
        if obj.object_name.endswith(
            ".parquet"
        )
    ]


def read_bronze_file(name):
    response = client.get_object(
        BRONZE_BUCKET,
        name,
    )

    try:
        data = response.read()

    finally:
        response.close()
        response.release_conn()

    return pl.read_parquet(
        io.BytesIO(data)
    )


def safe_split(values, index):
    if (
        not isinstance(values, list)
        or len(values) <= index
    ):
        return None

    value = values[index]

    if value == 2147483647:
        return None

    return value


def valid_time(value):
    if value in (
        None,
        -1,
        2147483647,
    ):
        return None

    return value


def parse_event(row):
    payload = json.loads(
        row["payload_json"]
    )

    filename = payload["filename"]
    sha256 = payload["sha256"]
    result = payload["results"]

    result_session_id = sha256

    session_rows = []
    entry_rows = []
    driver_rows = []
    lap_rows = []

    session_result = result.get(
        "sessionResult",
        {},
    )

    leaderboard = session_result.get(
        "leaderBoardLines",
        [],
    )

    session_rows.append({
        "result_session_id":
            result_session_id,

        "source_event_id":
            row["event_id"],

        "filename":
            filename,

        "file_sha256":
            sha256,

        "captured_at_utc":
            row["captured_at_utc"],

        "session_time_utc":
            parse_result_filename_time(
                filename
            ),

        "session_type":
            result.get("sessionType"),

        "track_name":
            result.get("trackName"),

        "session_index":
            result.get("sessionIndex"),

        "race_weekend_index":
            result.get(
                "raceWeekendIndex"
            ),

        "server_name":
            result.get("serverName"),

        "best_lap_ms":
            valid_time(
                session_result.get(
                    "bestlap"
                )
            ),

        "best_sector_1_ms":
            safe_split(
                session_result.get(
                    "bestSplits"
                ),
                0,
            ),

        "best_sector_2_ms":
            safe_split(
                session_result.get(
                    "bestSplits"
                ),
                1,
            ),

        "best_sector_3_ms":
            safe_split(
                session_result.get(
                    "bestSplits"
                ),
                2,
            ),

        "is_wet_session":
            bool(
                session_result.get(
                    "isWetSession",
                    0,
                )
            ),

        "result_type":
            session_result.get("type"),

        "entry_count":
            len(leaderboard),

        "lap_count":
            len(
                result.get("laps", [])
            ),
    })

    car_driver_lookup = {}

    for finishing_position, line in enumerate(
        leaderboard,
        start=1,
    ):
        car = line.get("car", {})
        timing = line.get("timing", {})

        car_id = car.get("carId")

        entry_id = (
            f"{result_session_id}:"
            f"{car_id}"
        )

        entry_rows.append({
            "result_session_id":
                result_session_id,

            "entry_id":
                entry_id,

            "finishing_position":
                finishing_position,

            "car_id":
                car_id,

            "race_number":
                car.get("raceNumber"),

            "car_model":
                car.get("carModel"),

            "cup_category":
                car.get("cupCategory"),

            "car_group":
                car.get("carGroup"),

            "team_name":
                car.get("teamName"),

            "nationality":
                car.get("nationality"),

            "last_lap_ms":
                valid_time(
                    timing.get("lastLap")
                ),

            "best_lap_ms":
                valid_time(
                    timing.get("bestLap")
                ),

            "total_time_ms":
                valid_time(
                    timing.get("totalTime")
                ),

            "lap_count":
                timing.get("lapCount"),

            "missing_mandatory_pitstop":
                line.get(
                    "missingMandatoryPitstop"
                ),
        })

        drivers = car.get(
            "drivers",
            [],
        )

        for driver_index, driver in enumerate(
            drivers
        ):
            driver_id = driver.get(
                "playerId"
            )

            first_name = (
                driver.get("firstName")
                or ""
            ).strip()

            last_name = (
                driver.get("lastName")
                or ""
            ).strip()

            full_name = (
                f"{first_name} "
                f"{last_name}"
            ).strip()

            driver_rows.append({
                "result_session_id":
                    result_session_id,

                "entry_id":
                    entry_id,

                "car_id":
                    car_id,

                "driver_index":
                    driver_index,

                "player_id":
                    driver_id,

                "first_name":
                    first_name,

                "last_name":
                    last_name,

                "driver_name":
                    full_name,

                "short_name":
                    driver.get(
                        "shortName"
                    ),
            })

            car_driver_lookup[
                (car_id, driver_index)
            ] = {
                "player_id":
                    driver_id,
                "driver_name":
                    full_name,
            }

    lap_numbers = {}

    for lap in result.get(
        "laps",
        [],
    ):
        car_id = lap.get("carId")

        driver_index = lap.get(
            "driverIndex"
        )

        key = car_id

        lap_numbers[key] = (
            lap_numbers.get(key, 0)
            + 1
        )

        driver = car_driver_lookup.get(
            (
                car_id,
                driver_index,
            ),
            {},
        )

        lap_rows.append({
            "result_session_id":
                result_session_id,

            "car_id":
                car_id,

            "driver_index":
                driver_index,

            "player_id":
                driver.get(
                    "player_id"
                ),

            "driver_name":
                driver.get(
                    "driver_name"
                ),

            "lap_number":
                lap_numbers[key],

            "lap_time_ms":
                valid_time(
                    lap.get("laptime")
                ),

            "is_valid_for_best":
                bool(
                    lap.get(
                        "isValidForBest",
                        False,
                    )
                ),

            "sector_1_ms":
                safe_split(
                    lap.get("splits"),
                    0,
                ),

            "sector_2_ms":
                safe_split(
                    lap.get("splits"),
                    1,
                ),

            "sector_3_ms":
                safe_split(
                    lap.get("splits"),
                    2,
                ),
        })

    return (
        session_rows,
        entry_rows,
        driver_rows,
        lap_rows,
    )


def write_dataset(
    rows,
    dataset,
):
    if not rows:
        return

    df = pl.DataFrame(rows)

    df = df.unique()

    output = io.BytesIO()

    df.write_parquet(
        output,
        compression="zstd",
    )

    object_name = (
        f"{dataset}/"
        f"processed_date="
        f"{datetime.now(timezone.utc):%Y-%m-%d}/"
        f"part-{uuid.uuid4()}.parquet"
    )

    data = output.getvalue()

    client.put_object(
        SILVER_BUCKET,
        object_name,
        io.BytesIO(data),
        len(data),
        content_type=(
            "application/octet-stream"
        ),
    )

    print(
        f"Silver write: "
        f"{df.height} rows "
        f"→ {object_name}"
    )


def main():
    print(
        "Results Silver "
        "transformation starting..."
    )

    processed = load_checkpoint()

    all_files = list_result_files()

    files = [
        f
        for f in all_files
        if f not in processed
    ]

    if not files:
        print(
            "No new results "
            "Bronze files to process"
        )
        return

    sessions = []
    entries = []
    drivers = []
    laps = []

    events_read = 0

    for filename in files:
        print(
            f"Reading {filename}"
        )

        df = read_bronze_file(
            filename
        )

        for row in df.iter_rows(
            named=True
        ):
            if (
                row["event_type"]
                !=
                "results.file_discovered"
            ):
                continue

            (
                session_rows,
                entry_rows,
                driver_rows,
                lap_rows,
            ) = parse_event(row)

            sessions.extend(
                session_rows
            )

            entries.extend(
                entry_rows
            )

            drivers.extend(
                driver_rows
            )

            laps.extend(
                lap_rows
            )

            events_read += 1

    write_dataset(
        sessions,
        "result_sessions",
    )

    write_dataset(
        entries,
        "result_entries",
    )

    write_dataset(
        drivers,
        "result_drivers",
    )

    write_dataset(
        laps,
        "result_laps",
    )

    processed.update(files)

    save_checkpoint(processed)

    print(
        f"Results events processed: "
        f"{events_read}"
    )

    print(
        f"Sessions: {len(sessions)}"
    )

    print(
        f"Entries: {len(entries)}"
    )

    print(
        f"Drivers: {len(drivers)}"
    )

    print(
        f"Laps: {len(laps)}"
    )

    print(
        "Results Silver "
        "transformation complete"
    )


if __name__ == "__main__":
    main()
