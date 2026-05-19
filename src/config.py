"""Shared configuration for the Kafka real-time ML assignment."""

import os
from pathlib import Path
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parents[1]
load_dotenv(BASE_DIR / ".env")

BOOTSTRAP_SERVERS = os.getenv("BOOTSTRAP_SERVERS", "")
API_KEY = os.getenv("API_KEY", "")
API_SECRET = os.getenv("API_SECRET", "")
RAW_TOPIC = os.getenv("RAW_TOPIC", "raw-data")
PREDICTIONS_TOPIC = os.getenv("PREDICTIONS_TOPIC", "predictions")
STREAM_FILE = os.getenv("STREAM_FILE", "data/air_quality_stream.csv")
PRODUCER_DELAY_SECONDS = float(os.getenv("PRODUCER_DELAY_SECONDS", "1"))
MAX_ROWS = int(os.getenv("MAX_ROWS", "120"))

MODEL_PATH = BASE_DIR / "models" / "air_quality_model.joblib"
METRICS_PATH = BASE_DIR / "models" / "model_metrics.json"

FEATURES = [
    "PT08S1_CO",
    "NMHC_GT",
    "C6H6_GT",
    "PT08S2_NMHC",
    "NOX_GT",
    "PT08S3_NOX",
    "NO2_GT",
    "PT08S4_NO2",
    "PT08S5_O3",
    "T",
    "RH",
    "AH",
]


def validate_kafka_config() -> None:
    """Raise a clear error if the Confluent Cloud credentials are missing."""
    missing = []
    if not BOOTSTRAP_SERVERS:
        missing.append("BOOTSTRAP_SERVERS")
    if not API_KEY:
        missing.append("API_KEY")
    if not API_SECRET:
        missing.append("API_SECRET")
    if missing:
        raise RuntimeError(
            "Missing Kafka configuration in .env: " + ", ".join(missing)
        )


def confluent_config(client_id: str, group_id: str | None = None) -> dict:
    """Configuration used by confluent-kafka Producer/Consumer/AdminClient."""
    validate_kafka_config()
    config = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": API_KEY,
        "sasl.password": API_SECRET,
        "client.id": client_id,
    }
    if group_id:
        config.update(
            {
                "group.id": group_id,
                "auto.offset.reset": "latest",
                "enable.auto.commit": True,
            }
        )
    return config
