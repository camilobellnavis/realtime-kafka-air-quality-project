"""Train an offline ML model and save it for the Faust Streams processor.

Run:
    python -m src.train_model
"""

from __future__ import annotations

import json
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import RandomForestRegressor
from sklearn.impute import SimpleImputer
from sklearn.metrics import (
    accuracy_score,
    f1_score,
    mean_absolute_error,
    mean_squared_error,
    r2_score,
)
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline

from src.config import BASE_DIR, FEATURES, MODEL_PATH, METRICS_PATH
from src.data_utils import TARGET, build_stream_file, find_dataset_file, load_air_quality

CO_ALERT_THRESHOLD = 2.0


def update_readme_metrics(metrics: dict) -> None:
    """Update the metrics block in README.md after training."""
    readme_path = BASE_DIR / "README.md"
    if not readme_path.exists():
        return

    start = "<!-- MODEL_METRICS_START -->"
    end = "<!-- MODEL_METRICS_END -->"
    content = readme_path.read_text(encoding="utf-8")
    block = f"""{start}
| Metric | Value |
|---|---:|
| Dataset file | `{metrics['dataset_file']}` |
| Rows used | {metrics['rows_used']} |
| Target | CO concentration, `CO(GT)` |
| Regression R² | {metrics['r2']:.4f} |
| MAE | {metrics['mae']:.4f} |
| RMSE | {metrics['rmse']:.4f} |
| High-CO threshold | {metrics['co_alert_threshold']} mg/m³ |
| Accuracy for high-CO flag | {metrics['high_co_accuracy']:.4f} |
| F1 for high-CO flag | {metrics['high_co_f1']:.4f} |
{end}"""

    if start in content and end in content:
        before = content.split(start)[0]
        after = content.split(end)[1]
        readme_path.write_text(before + block + after, encoding="utf-8")


def main() -> None:
    dataset_path = find_dataset_file()
    df = load_air_quality(dataset_path)

    X = df[FEATURES]
    y = df[TARGET]

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42
    )

    model = Pipeline(
        steps=[
            ("imputer", SimpleImputer(strategy="median")),
            (
                "regressor",
                RandomForestRegressor(
                    n_estimators=160,
                    random_state=42,
                    min_samples_leaf=2,
                    n_jobs=-1,
                ),
            ),
        ]
    )

    model.fit(X_train, y_train)
    predictions = model.predict(X_test)

    y_true_high = (y_test >= CO_ALERT_THRESHOLD).astype(int)
    y_pred_high = (predictions >= CO_ALERT_THRESHOLD).astype(int)

    metrics = {
        "dataset_file": str(dataset_path.relative_to(BASE_DIR)),
        "rows_used": int(len(df)),
        "features": FEATURES,
        "target": TARGET,
        "co_alert_threshold": CO_ALERT_THRESHOLD,
        "r2": float(r2_score(y_test, predictions)),
        "mae": float(mean_absolute_error(y_test, predictions)),
        "rmse": float(np.sqrt(mean_squared_error(y_test, predictions))),
        "high_co_accuracy": float(accuracy_score(y_true_high, y_pred_high)),
        "high_co_f1": float(f1_score(y_true_high, y_pred_high, zero_division=0)),
    }

    MODEL_PATH.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(
        {
            "model": model,
            "features": FEATURES,
            "target": TARGET,
            "co_alert_threshold": CO_ALERT_THRESHOLD,
            "metrics": metrics,
        },
        MODEL_PATH,
    )

    METRICS_PATH.write_text(json.dumps(metrics, indent=2), encoding="utf-8")

    stream_output = BASE_DIR / "data" / "air_quality_stream.csv"
    build_stream_file(df, stream_output)
    update_readme_metrics(metrics)

    print("Model trained and saved:", MODEL_PATH)
    print("Metrics saved:", METRICS_PATH)
    print("Stream file generated:", stream_output)
    print(json.dumps(metrics, indent=2))


if __name__ == "__main__":
    main()
