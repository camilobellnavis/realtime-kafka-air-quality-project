"""Data preparation helpers for the UCI Air Quality dataset."""

from __future__ import annotations

from pathlib import Path
import pandas as pd
import numpy as np

from src.config import FEATURES, BASE_DIR

COLUMN_RENAME = {
    "CO(GT)": "CO_GT",
    "PT08.S1(CO)": "PT08S1_CO",
    "NMHC(GT)": "NMHC_GT",
    "C6H6(GT)": "C6H6_GT",
    "PT08.S2(NMHC)": "PT08S2_NMHC",
    "NOx(GT)": "NOX_GT",
    "PT08.S3(NOx)": "PT08S3_NOX",
    "NO2(GT)": "NO2_GT",
    "PT08.S4(NO2)": "PT08S4_NO2",
    "PT08.S5(O3)": "PT08S5_O3",
}

TARGET = "CO_GT"


def find_dataset_file() -> Path:
    """Find the real UCI file if present; otherwise use the bundled demo file."""
    candidates = [
        BASE_DIR / "data" / "AirQualityUCI.csv",
        BASE_DIR / "data" / "AirQualityUCI.xlsx",
        BASE_DIR / "data" / "air_quality_sample.csv",
    ]
    for path in candidates:
        if path.exists():
            return path
    raise FileNotFoundError(
        "No dataset found. Place AirQualityUCI.csv in the data/ folder or use the sample file."
    )


def load_air_quality(path: str | Path | None = None) -> pd.DataFrame:
    """Load and clean the UCI Air Quality dataset.

    The original CSV uses semicolon separators and decimal commas. Missing values are encoded as -200.
    """
    dataset_path = Path(path) if path else find_dataset_file()

    if dataset_path.suffix.lower() in [".xlsx", ".xls"]:
        df = pd.read_excel(dataset_path)
    else:
        # The official UCI CSV uses ';' separator and ',' decimal mark.
        df = pd.read_csv(dataset_path, sep=";", decimal=",", engine="python")

    # Drop empty columns sometimes produced by the trailing separator in the UCI CSV.
    df = df.dropna(axis=1, how="all")
    df = df.rename(columns=COLUMN_RENAME)

    # Some exported versions already use sanitized names; this makes the script tolerant.
    for original, renamed in COLUMN_RENAME.items():
        if original in df.columns and renamed not in df.columns:
            df = df.rename(columns={original: renamed})

    required = [TARGET] + FEATURES
    missing_cols = [col for col in required if col not in df.columns]
    if missing_cols:
        raise ValueError(f"Dataset is missing required columns: {missing_cols}")

    # Convert all model columns to numeric and handle UCI missing value marker.
    for col in required:
        df[col] = pd.to_numeric(df[col], errors="coerce")
        df[col] = df[col].replace(-200, np.nan)

    # Keep rows where target exists. Feature NaNs are handled by SimpleImputer in the model pipeline.
    df = df.dropna(subset=[TARGET]).copy()

    if "Date" in df.columns and "Time" in df.columns:
        df["timestamp"] = df["Date"].astype(str) + " " + df["Time"].astype(str)
    elif "timestamp" not in df.columns:
        df["timestamp"] = pd.date_range("2026-01-01", periods=len(df), freq="h").astype(str)

    return df


def build_stream_file(df: pd.DataFrame, output_path: Path) -> None:
    """Create a compact CSV used by producer.py to replay events."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    stream_df = df[["timestamp", TARGET] + FEATURES].copy()
    stream_df = stream_df.rename(columns={TARGET: "actual_co"})
    stream_df.insert(0, "event_id", range(1, len(stream_df) + 1))
    stream_df.insert(1, "source", "uci-air-quality-sensor")
    stream_df.to_csv(output_path, index=False)
