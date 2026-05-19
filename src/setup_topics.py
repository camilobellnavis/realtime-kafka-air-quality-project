"""Create the Kafka topics required by the assignment.

Run:
    python -m src.setup_topics
"""

from __future__ import annotations

from confluent_kafka.admin import AdminClient, NewTopic

from src.config import RAW_TOPIC, PREDICTIONS_TOPIC, confluent_config


def main() -> None:
    admin = AdminClient(confluent_config(client_id="topic-admin"))
    topics = [
        NewTopic(RAW_TOPIC, num_partitions=1, replication_factor=3),
        NewTopic(PREDICTIONS_TOPIC, num_partitions=1, replication_factor=3),
    ]

    futures = admin.create_topics(topics)
    for topic_name, future in futures.items():
        try:
            future.result()
            print(f"Created topic: {topic_name}")
        except Exception as exc:
            if "already exists" in str(exc).lower():
                print(f"Topic already exists: {topic_name}")
            else:
                print(f"Failed to create topic {topic_name}: {exc}")


if __name__ == "__main__":
    main()
