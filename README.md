# Real-Time Streaming with Apache Kafka and Faust

## Project Overview

This repository implements a small real-time streaming application using Apache Kafka and Python. The pipeline reads rows from the UCI Air Quality dataset, publishes them as live JSON events to a Kafka topic, processes them with a Faust Streams API agent, runs a pre-trained machine learning model, and publishes predictions to an output Kafka topic.

## Assignment Requirements Covered

| Requirement | Implementation |
|---|---|
| Producer | `src/producer.py` reads dataset rows and publishes JSON events to `raw-data` at approximately 1 row/second. |
| Streams Processor | `src/stream_processor.py` uses Faust `@app.agent(raw_topic)` to consume, predict, and publish results. |
| Output Consumer | `src/output_consumer.py` reads from `predictions` and prints readable live results. |
| ML Model | `src/train_model.py` trains a Random Forest model offline and saves it as `models/air_quality_model.joblib`. |
| README | This file explains the dataset, setup, execution steps, library used, and model performance. |
| Video Demo | See `docs/video_demo_script.md` for the 2–3 minute recording script. |

## Dataset Chosen

**Dataset:** Air Quality (UCI Machine Learning Repository)  
**Task:** Predict CO concentration, `CO(GT)`, from air-quality sensor readings.  
**Why this dataset:** It is an IoT-style time-series dataset based on gas sensor measurements and is a strong fit for real-time streaming.

The final model should be trained with the full UCI dataset file named:

```text
data/AirQualityUCI.csv
```

A small `data/air_quality_sample.csv` file is included only for smoke testing the code. For final grading, download the full UCI dataset and place the real CSV in the `data/` folder, then rerun training.

## Architecture

```text
Air Quality CSV
      |
      v
Producer: src/producer.py
      |
      v
Kafka topic: raw-data
      |
      v
Faust Streams Processor: src/stream_processor.py
      |
      v
Kafka topic: predictions
      |
      v
Output Consumer: src/output_consumer.py
```

## Streams Library Used

This project uses **Python + Faust**.

The stream processing component is not a plain consumer loop. It uses a Faust application and an agent:

```python
@app.agent(raw_topic)
async def predict_co_concentration(stream):
    async for event in stream:
        ...
```

## Setup Instructions

### 1. Create a virtual environment

Windows PowerShell:

```bash
python -m venv .venv
.\.venv\Scripts\activate
```

macOS/Linux:

```bash
python3 -m venv .venv
source .venv/bin/activate
```

### 2. Install dependencies

```bash
pip install -r requirements.txt
```

### 3. Configure Confluent Cloud credentials

Copy the example environment file:

```bash
cp .env.example .env
```

On Windows PowerShell:

```powershell
copy .env.example .env
```

Then fill in:

```text
BOOTSTRAP_SERVERS=your-bootstrap-server:9092
API_KEY=your-api-key
API_SECRET=your-api-secret
```

Do not commit `.env` to GitHub.

### 4. Create Kafka topics

```bash
python -m src.setup_topics
```

Expected topics:

```text
raw-data
predictions
```

### 5. Train the ML model offline

Place the full UCI dataset here:

```text
data/AirQualityUCI.csv
```

Then run:

```bash
python -m src.train_model
```

This creates:

```text
models/air_quality_model.joblib
data/air_quality_stream.csv
models/model_metrics.json
```

## Model Performance

The model is a `RandomForestRegressor`. Since the assignment asks for accuracy and F1, this project reports them by converting the regression output into a high-CO alert classification:

```text
high_co_alert = predicted_CO >= 2.0 mg/m³
```

<!-- MODEL_METRICS_START -->
| Metric | Value |
|---|---:|
| Dataset file | `data/air_quality_sample.csv` |
| Rows used | 500 |
| Target | CO concentration, `CO(GT)` |
| Regression R² | 0.9070 |
| MAE | 0.1472 |
| RMSE | 0.1870 |
| High-CO threshold | 2.0 mg/m³ |
| Accuracy for high-CO flag | 0.9300 |
| F1 for high-CO flag | 0.8293 |
<!-- MODEL_METRICS_END -->

After running `python -m src.train_model`, this table is automatically updated.

## How to Run the Real-Time Pipeline

Open three terminals in the project root.

### Terminal 1 — Start the Faust Streams processor

```bash
faust -A src.stream_processor worker -l info
```

### Terminal 2 — Start the output consumer

```bash
python -m src.output_consumer
```

### Terminal 3 — Start the producer

```bash
python -m src.producer
```

The producer sends approximately one row per second to Kafka. The Faust processor receives each row, applies the ML model, and sends predictions to the `predictions` topic. The output consumer prints the predictions live.

## Example Output

```text
Prediction ID : 8a1d9e19-9e99-49d5-bf7e-c75bfb0f3fa1
Event ID      : 31
Timestamp     : 10/03/2004 18.00.00
Predicted CO  : 2.1841 mg/m³
Actual CO     : 2.6 mg/m³
Abs. Error    : 0.4159
Risk Level    : HIGH
High CO Alert : True
```
