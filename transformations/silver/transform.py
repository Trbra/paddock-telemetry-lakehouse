import io
import json
import os
import uuid
from datetime import datetime, timezone

import polars as pl
from minio import Minio


MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "minio:9000")
MINIO_ACCESS_KEY = os.environ["MINIO_ACCESS_KEY"]
MINIO_SECRET_KEY = os.environ["MINIO_SECRET_KEY"]

BRONZE_BUCKET = "bronze"
SILVER_BUCKET = "silver"

CHECKPOINT_OBJECT = "silver_transform/processed_files.json"

client = Minio(
    MINIO_ENDPOINT,
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=False,
)

def validate_telemetry(df):
    valid = df.filter(
        pl.col("event_id").is_not_null()
        & pl.col("captured_at_utc").is_not_null()
        & pl.col("speed_kph").is_between(0, 500)
        & pl.col("throttle").is_between(0, 1)
        & pl.col("brake").is_between(0, 1)
        & pl.col("rpm").is_between(0, 20000)
    )

    invalid = df.join(
        valid.select("event_id"),
        on="event_id",
        how="anti",
    )

    return valid, invalid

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

def ensure_bucket():
    if not client.bucket_exists(SILVER_BUCKET):
        client.make_bucket(SILVER_BUCKET)


def list_bronze_files():
    return [
        obj.object_name
        for obj in client.list_objects(
            BRONZE_BUCKET,
            prefix="events/",
            recursive=True,
        )
        if obj.object_name.endswith(".parquet")
    ]


def read_parquet_object(object_name):
    response = client.get_object(
        BRONZE_BUCKET,
        object_name,
    )

    try:
        data = response.read()
    finally:
        response.close()
        response.release_conn()

    return pl.read_parquet(io.BytesIO(data))


def transform_telemetry(df):
    telemetry = (
        df
        .filter(
            pl.col("event_type") == "telemetry.sample"
        )
        .unique(subset=["event_id"])
        .with_columns([
            pl.col("payload_json")
            .str.json_path_match("$.packet_id")
            .cast(pl.Int64, strict=False)
            .alias("packet_id"),

            pl.col("payload_json")
            .str.json_path_match("$.throttle")
            .cast(pl.Float64, strict=False)
            .alias("throttle"),

            pl.col("payload_json")
            .str.json_path_match("$.brake")
            .cast(pl.Float64, strict=False)
            .alias("brake"),

            pl.col("payload_json")
            .str.json_path_match("$.fuel_litres")
            .cast(pl.Float64, strict=False)
            .alias("fuel_litres"),

            pl.col("payload_json")
            .str.json_path_match("$.gear_raw")
            .cast(pl.Int64, strict=False)
            .alias("gear_raw"),

            pl.col("payload_json")
            .str.json_path_match("$.rpm")
            .cast(pl.Int64, strict=False)
            .alias("rpm"),

            pl.col("payload_json")
            .str.json_path_match("$.steering")
            .cast(pl.Float64, strict=False)
            .alias("steering"),

            pl.col("payload_json")
            .str.json_path_match("$.speed_kph")
            .cast(pl.Float64, strict=False)
            .alias("speed_kph"),

            pl.col("payload_json")
            .str.json_path_match("$.completed_laps")
            .cast(pl.Int64, strict=False)
            .alias("completed_laps"),

            pl.col("payload_json")
            .str.json_path_match("$.current_lap_time_ms")
            .cast(pl.Int64, strict=False)
            .alias("current_lap_time_ms"),

            pl.col("payload_json")
            .str.json_path_match("$.last_lap_time_ms")
            .cast(pl.Int64, strict=False)
            .alias("last_lap_time_ms"),

            pl.col("payload_json")
            .str.json_path_match("$.best_lap_time_ms")
            .cast(pl.Int64, strict=False)
            .alias("best_lap_time_ms"),

            pl.col("payload_json")
            .str.json_path_match("$.position")
            .cast(pl.Int64, strict=False)
            .alias("position"),

            pl.col("payload_json")
            .str.json_path_match("$.sector")
            .cast(pl.Int64, strict=False)
            .alias("sector"),

	    pl.col("payload_json")
	    .str.json_path_match("$.is_in_pit")
	    .str.to_lowercase()
	    .eq("true")
            .alias("is_in_pit"),

            pl.col("payload_json")
            .str.json_path_match("$.session_time_left")
            .cast(pl.Float64, strict=False)
            .alias("session_time_left"),

            pl.col("payload_json")
            .str.json_path_match("$.distance_traveled")
            .cast(pl.Float64, strict=False)
            .alias("distance_traveled"),

            pl.col("payload_json")
            .str.json_path_match("$.acc_status")
            .cast(pl.Int64, strict=False)
            .alias("acc_status"),

            pl.col("payload_json")
            .str.json_path_match("$.acc_session_type")
            .cast(pl.Int64, strict=False)
            .alias("acc_session_type"),
        ])
        .drop("payload_json")
        .sort("captured_at_utc")
    )

    return telemetry

def transform_session_events(df):
    return (
        df
        .filter(
            pl.col("event_type").is_in([
                "session.started",
                "session.ended",
            ])
        )
        .unique(subset=["event_id"])
        .with_columns([
            pl.col("payload_json")
            .str.json_path_match("$.started_at_utc")
            .alias("started_at_utc"),

            pl.col("payload_json")
            .str.json_path_match("$.ended_at_utc")
            .alias("ended_at_utc"),

            pl.col("payload_json")
            .str.json_path_match("$.reason")
            .alias("end_reason"),

            pl.col("payload_json")
            .str.json_path_match("$.acc_status")
            .cast(pl.Int64, strict=False)
            .alias("acc_status"),

            pl.col("payload_json")
            .str.json_path_match("$.acc_session_type")
            .cast(pl.Int64, strict=False)
            .alias("acc_session_type"),
        ])
        .drop("payload_json")
        .sort("captured_at_utc")
    )

def write_quarantine(df, dataset, reason):
    if df.is_empty():
        return

    output = io.BytesIO()

    df = df.with_columns(
        pl.lit(reason).alias("quarantine_reason")
    )

    df.write_parquet(
        output,
        compression="zstd",
    )

    object_name = (
        f"{dataset}/"
        f"quarantine_date="
        f"{datetime.now(timezone.utc):%Y-%m-%d}/"
        f"part-{uuid.uuid4()}.parquet"
    )

    data = output.getvalue()

    client.put_object(
        "quarantine",
        object_name,
        io.BytesIO(data),
        length=len(data),
        content_type="application/octet-stream",
    )

    print(
        f"Quarantine write: "
        f"{df.height} rows → {object_name}"
    )

def transform_laps(df):
    return (
        df
        .filter(
            pl.col("event_type")
            == "telemetry.lap_completed"
        )
        .unique(subset=["event_id"])
        .with_columns([
            pl.col("payload_json")
            .str.json_path_match("$.lap_number")
            .cast(pl.Int64, strict=False)
            .alias("lap_number"),

            pl.col("payload_json")
            .str.json_path_match("$.lap_time_ms")
            .cast(pl.Int64, strict=False)
            .alias("lap_time_ms"),

            pl.col("payload_json")
            .str.json_path_match("$.best_lap_time_ms")
            .cast(pl.Int64, strict=False)
            .alias("best_lap_time_ms"),

            pl.col("payload_json")
            .str.json_path_match("$.position")
            .cast(pl.Int64, strict=False)
            .alias("position"),

            pl.col("payload_json")
            .str.json_path_match("$.sector")
            .cast(pl.Int64, strict=False)
            .alias("sector"),
        ])
        .drop("payload_json")
        .sort("captured_at_utc")
    )

def write_silver(df, dataset):
    if df.is_empty():
        return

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
        length=len(data),
        content_type="application/octet-stream",
    )

    print(
        f"Silver write: "
        f"{df.height} rows → {object_name}"
    )


def main():
    print("Silver transformation starting...")

    ensure_bucket()

    all_files = list_bronze_files()
    processed_files = load_checkpoint()

    files = [
        f
        for f in all_files
        if f not in processed_files
    ]

    if not files:
        print("No Bronze files to process")
        return

    frames = []

    for object_name in files:
        print(f"Reading {object_name}")

        frames.append(
            read_parquet_object(object_name)
        )

    bronze = pl.concat(
        frames,
        how="diagonal_relaxed",
    )

    if "session_key" not in bronze.columns:
        bronze = bronze.with_columns(
            pl.lit(None)
            .cast(pl.String)
            .alias("session_key")
        )

    print(
        f"Read {bronze.height} Bronze events"
    )

    bronze = bronze.unique(
        subset=["event_id"]
    )

    telemetry = transform_telemetry(bronze)

    telemetry, invalid_telemetry = validate_telemetry(
        telemetry
    )

    sessions = transform_session_events(bronze)

    laps = transform_laps(bronze)

    total = telemetry.height + invalid_telemetry.height

    quality_rate = (
        telemetry.height / total * 100
        if total
        else 100
    )

    print(
        f"Telemetry quality: "
        f"{telemetry.height}/{total} valid "
        f"({quality_rate:.2f}%)"
    )

    write_silver(
        telemetry,
        "telemetry_samples",
    )

    write_silver(
        sessions,
        "sessions",
    )

    write_silver(
        laps,
        "laps",
    )

    print("Silver transformation complete")

    write_quarantine(
        invalid_telemetry,
        "telemetry_samples",
        "failed_telemetry_validation",
    )

    processed_files.update(files)

    save_checkpoint(processed_files)

    print(
        f"Checkpoint updated: "
        f"{len(files)} Bronze files processed"
    )

if __name__ == "__main__":
    main()
