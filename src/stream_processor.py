"""Faust Streams processor: consumes raw-data, runs ML prediction, publishes predictions.

Run:
    faust -A src.stream_processor worker -l info
"""

from __future__ import annotations

import ssl
from datetime import datetime, timezone
from typing import Optional
from uuid import uuid4

import faust
import joblib
import pandas as pd

from src.config import (
    API_KEY,
    API_SECRET,
    BOOTSTRAP_SERVERS,
    FEATURES,
    MODEL_PATH,
    PREDICTIONS_TOPIC,
    RAW_TOPIC,
    validate_kafka_config,
)

validate_kafka_config()

if not MODEL_PATH.exists():
    raise FileNotFoundError(
        f"Model file not found at {MODEL_PATH}. Run `python -m src.train_model` first."
    )

model_bundle = joblib.load(MODEL_PATH)
model = model_bundle["model"]
feature_names = model_bundle["features"]
co_alert_threshold = float(model_bundle["co_alert_threshold"])

credentials = faust.SASLCredentials(
    username=API_KEY,
    password=API_SECRET,
    mechanism="PLAIN",
    ssl_context=ssl.create_default_context(),
)

app = faust.App(
    "air-quality-ml-streams-app",
    broker=f"kafka://{BOOTSTRAP_SERVERS}",
    broker_credentials=credentials,
    value_serializer="json",
    store="memory://",
    topic_partitions=1,
    autodiscover=False,
)


class RawAirQualityEvent(faust.Record, serializer="json"):
    event_id: int
    source: str
    timestamp: str
    actual_co: Optional[float]
    PT08S1_CO: Optional[float]
    NMHC_GT: Optional[float]
    C6H6_GT: Optional[float]
    PT08S2_NMHC: Optional[float]
    NOX_GT: Optional[float]
    PT08S3_NOX: Optional[float]
    NO2_GT: Optional[float]
    PT08S4_NO2: Optional[float]
    PT08S5_O3: Optional[float]
    T: Optional[float]
    RH: Optional[float]
    AH: Optional[float]


class PredictionEvent(faust.Record, serializer="json"):
    prediction_id: str
    event_id: int
    source: str
    timestamp: str
    predicted_co: float
    actual_co: Optional[float]
    absolute_error: Optional[float]
    high_co_alert: bool
    risk_level: str
    model_name: str
    processed_at_utc: str


raw_topic = app.topic(RAW_TOPIC, value_type=RawAirQualityEvent)
predictions_topic = app.topic(PREDICTIONS_TOPIC, value_type=PredictionEvent)


@app.agent(raw_topic)
async def predict_co_concentration(stream):
    """Dedicated Streams API agent: raw Kafka events -> ML inference -> predictions topic."""
    async for event in stream:
        feature_payload = {feature: getattr(event, feature) for feature in feature_names}
        input_df = pd.DataFrame([feature_payload], columns=feature_names)
        predicted_co = float(model.predict(input_df)[0])
        high_alert = predicted_co >= co_alert_threshold
        risk_level = "HIGH" if high_alert else "NORMAL"

        absolute_error = None
        if event.actual_co is not None:
            absolute_error = abs(predicted_co - float(event.actual_co))

        prediction = PredictionEvent(
            prediction_id=str(uuid4()),
            event_id=event.event_id,
            source=event.source,
            timestamp=event.timestamp,
            predicted_co=round(predicted_co, 4),
            actual_co=event.actual_co,
            absolute_error=round(absolute_error, 4) if absolute_error is not None else None,
            high_co_alert=high_alert,
            risk_level=risk_level,
            model_name="RandomForestRegressor",
            processed_at_utc=datetime.now(timezone.utc).isoformat(),
        )

        await predictions_topic.send(key=str(event.event_id), value=prediction)
        print(
            f"event_id={event.event_id} predicted_CO={prediction.predicted_co} "
            f"actual_CO={prediction.actual_co} risk={prediction.risk_level}"
        )
