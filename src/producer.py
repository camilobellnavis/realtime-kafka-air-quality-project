"""Kafka producer: replays Air Quality rows as live JSON events.

Run:
    python -m src.producer
"""

from __future__ import annotations

import json
import time
from pathlib import Path

import pandas as pd
from confluent_kafka import Producer

from src.config import (
    BASE_DIR,
    FEATURES,
    MAX_ROWS,
    PRODUCER_DELAY_SECONDS,
    RAW_TOPIC,
    STREAM_FILE,
    confluent_config,
)


def delivery_report(err, msg) -> None:
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(
            f"Sent event to {msg.topic()} partition={msg.partition()} offset={msg.offset()}"
        )


def clean_value(value):
    if pd.isna(value):
        return None
    if isinstance(value, float):
        return round(value, 4)
    return value


def main() -> None:
    stream_path = BASE_DIR / STREAM_FILE
    if not stream_path.exists():
        raise FileNotFoundError(
            f"Stream file not found: {stream_path}. Run `python -m src.train_model` first."
        )

    producer = Producer(confluent_config(client_id="air-quality-producer"))
    df = pd.read_csv(stream_path).head(MAX_ROWS)

    print(f"Streaming {len(df)} rows to Kafka topic `{RAW_TOPIC}`")
    print(f"Delay: {PRODUCER_DELAY_SECONDS} second(s) between events")

    for _, row in df.iterrows():
        event = {
            "event_id": int(row["event_id"]),
            "source": str(row["source"]),
            "timestamp": str(row["timestamp"]),
            "actual_co": clean_value(row.get("actual_co")),
        }
        for feature in FEATURES:
            event[feature] = clean_value(row[feature])

        producer.produce(
            RAW_TOPIC,
            key=str(event["event_id"]),
            value=json.dumps(event).encode("utf-8"),
            callback=delivery_report,
        )
        producer.poll(0)
        print(
            f"event_id={event['event_id']} actual_CO={event['actual_co']} timestamp={event['timestamp']}"
        )
        time.sleep(PRODUCER_DELAY_SECONDS)

    producer.flush()
    print("Producer finished.")


if __name__ == "__main__":
    main()
