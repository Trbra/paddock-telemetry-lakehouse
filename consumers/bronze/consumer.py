import io
import json
import os
import time
import uuid
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq

from confluent_kafka import Consumer, KafkaError, TopicPartition
from minio import Minio

from paddock_schemas.events import EventEnvelope

REDPANDA_BOOTSTRAP = os.getenv(
    "REDPANDA_BOOTSTRAP",
    "redpanda:9092"
)

MINIO_ENDPOINT = os.getenv(
    "MINIO_ENDPOINT",
    "minio:9000"
)

MINIO_ACCESS_KEY = os.environ["MINIO_ACCESS_KEY"]
MINIO_SECRET_KEY = os.environ["MINIO_SECRET_KEY"]

BRONZE_BUCKET = "bronze"

MAX_BATCH_SIZE = 5000
MAX_BATCH_AGE_SECONDS = 30


consumer = Consumer({
    "bootstrap.servers": REDPANDA_BOOTSTRAP,
    "group.id": "bronze-writer-v2",
    "enable.auto.commit": False,
    "auto.offset.reset": "earliest"
})


minio_client = Minio(
    MINIO_ENDPOINT,
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=False
)


def ensure_bucket():
    if not minio_client.bucket_exists(BRONZE_BUCKET):
        minio_client.make_bucket(BRONZE_BUCKET)


def normalize_event(event):
    captured = datetime.fromisoformat(
        event["captured_at_utc"].replace("Z", "+00:00")
    )

    return {
        "event_id": event["event_id"],
        "schema_version": event["schema_version"],
        "event_type": event["event_type"],
        "source_system": event.get("source_system", "unknown"),
        "agent_id": event.get("agent_id"),
	"session_key": event.get("session_key"),
        "captured_at_utc": captured,
        "payload_json": json.dumps(event["payload"])
    }


def build_object_path(rows):
    first = rows[0]

    captured = first["captured_at_utc"]

    source = (
        first["source_system"]
        or "unknown"
    ).lower()

    batch_id = str(uuid.uuid4())

    return (
        f"events/"
        f"source_system={source}/"
        f"event_date={captured:%Y-%m-%d}/"
        f"hour={captured:%H}/"
        f"batch-{batch_id}.parquet"
    )


def write_batch(rows):
    table = pa.Table.from_pylist(rows)

    output = io.BytesIO()

    pq.write_table(
        table,
        output,
        compression="snappy"
    )

    data = output.getvalue()

    object_path = build_object_path(rows)

    minio_client.put_object(
        BRONZE_BUCKET,
        object_path,
        io.BytesIO(data),
        length=len(data),
        content_type="application/octet-stream"
    )

    return object_path


def commit_offsets(messages):
    latest_offsets = {}

    for msg in messages:
        key = (msg.topic(), msg.partition())

        next_offset = msg.offset() + 1

        current = latest_offsets.get(key)

        if current is None or next_offset > current:
            latest_offsets[key] = next_offset

    offsets = [
        TopicPartition(topic, partition, offset)
        for (topic, partition), offset
        in latest_offsets.items()
    ]

    consumer.commit(
        offsets=offsets,
        asynchronous=False
    )


def flush_batch(rows, messages):
    if not rows:
        return

    object_path = write_batch(rows)

    commit_offsets(messages)

    print(
        f"Bronze batch written: "
        f"{len(rows)} events → {object_path}"
    )


def main():
    print("Bronze micro-batch consumer starting...")

    ensure_bucket()

    consumer.subscribe(["telemetry.raw"])

    rows = []
    messages = []

    batch_started = time.monotonic()

    try:
        while True:

            msg = consumer.poll(1.0)

            if msg is not None:

                if msg.error():

                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        print(f"Kafka error: {msg.error()}")

                else:

                    try:
                        raw_event = json.loads(
                            msg.value().decode("utf-8")
			)

                        validated = EventEnvelope.model_validate(
                            raw_event
                        )

                        event = validated.model_dump(
                            mode="json"
                        )

                        rows.append(
                            normalize_event(event)
                        )

                        messages.append(msg)

                    except Exception as exc:
                        print(
                            f"Invalid event: {exc}"
                        )

            age = time.monotonic() - batch_started

            should_flush = (
                len(rows) >= MAX_BATCH_SIZE
                or (
                    rows
                    and age >= MAX_BATCH_AGE_SECONDS
                )
            )

            if should_flush:

                try:
                    flush_batch(rows, messages)

                    rows = []
                    messages = []
                    batch_started = time.monotonic()

                except Exception as exc:
                    print(
                        f"Batch write failed: {exc}"
                    )

                    time.sleep(5)

    finally:

        if rows:
            try:
                flush_batch(rows, messages)
            except Exception as exc:
                print(
                    f"Final batch failed: {exc}"
                )

        consumer.close()


if __name__ == "__main__":
    main()
