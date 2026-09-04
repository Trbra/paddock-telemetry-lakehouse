import json
import os

from confluent_kafka import Producer


REDPANDA_BOOTSTRAP = os.getenv(
    "REDPANDA_BOOTSTRAP",
    "redpanda:9092"
)

producer = Producer({
    "bootstrap.servers": REDPANDA_BOOTSTRAP,
    "enable.idempotence": True,
    "acks": "all"
})


def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        print(
            f"Message delivered to "
            f"{msg.topic()} [{msg.partition()}]"
        )


def publish_event(topic: str, event: dict):
    producer.produce(
        topic=topic,
        key=event["event_id"],
        value=json.dumps(event),
        callback=delivery_report
    )

    producer.flush()
