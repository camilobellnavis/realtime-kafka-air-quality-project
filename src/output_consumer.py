"""Output consumer: reads predictions and prints them in a readable format.

Run:
    python -m src.output_consumer
"""

from __future__ import annotations

import json
from confluent_kafka import Consumer

from src.config import PREDICTIONS_TOPIC, confluent_config


def main() -> None:
    consumer = Consumer(
        confluent_config(
            client_id="air-quality-output-consumer",
            group_id="air-quality-output-console-group",
        )
    )
    consumer.subscribe([PREDICTIONS_TOPIC])

    print(f"Listening for predictions on topic `{PREDICTIONS_TOPIC}`...")
    print("Press CTRL+C to stop.\n")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"Consumer error: {msg.error()}")
                continue

            payload = json.loads(msg.value().decode("utf-8"))
            print("=" * 88)
            print(f"Prediction ID : {payload.get('prediction_id')}")
            print(f"Event ID      : {payload.get('event_id')}")
            print(f"Timestamp     : {payload.get('timestamp')}")
            print(f"Predicted CO  : {payload.get('predicted_co')} mg/m³")
            print(f"Actual CO     : {payload.get('actual_co')} mg/m³")
            print(f"Abs. Error    : {payload.get('absolute_error')}")
            print(f"Risk Level    : {payload.get('risk_level')}")
            print(f"High CO Alert : {payload.get('high_co_alert')}")
            print(f"Processed UTC : {payload.get('processed_at_utc')}")
    except KeyboardInterrupt:
        print("\nStopping output consumer...")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
