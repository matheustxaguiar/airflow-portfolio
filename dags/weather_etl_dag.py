"""
Weather ETL Pipeline
--------------------
Extracts daily weather forecast data from the Open-Meteo API (no API key required),
transforms it into a structured format, validates it, and loads it as a Parquet file.

Pipeline steps:
    extract  →  validate  →  branch  →  transform  →  load
                                     ↘  skip_load  (if data is empty)

Author: matheustxaguiar
"""

import json
import os
from datetime import datetime, timedelta

import pandas as pd
import requests
from airflow.decorators import dag, task
from airflow.operators.python import BranchPythonOperator

# ─── Config ───────────────────────────────────────────────────────────────────

CITY = "São Paulo"
LATITUDE = -23.5505
LONGITUDE = -46.6333
OUTPUT_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "weather")

DEFAULT_ARGS = {
    "owner": "matheustxaguiar",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

# ─── DAG ──────────────────────────────────────────────────────────────────────


@dag(
    dag_id="weather_etl_pipeline",
    description="Extracts daily weather data from Open-Meteo API, transforms and loads as Parquet.",
    schedule="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["etl", "weather", "open-meteo", "portfolio"],
)
def weather_etl_pipeline():

    # ── Task 1: Extract ────────────────────────────────────────────────────────

    @task()
    def extract() -> dict:
        """
        Calls the Open-Meteo API and returns raw JSON payload.
        Fetches the next 7 days of daily weather variables.
        """
        url = "https://api.open-meteo.com/v1/forecast"
        params = {
            "latitude": LATITUDE,
            "longitude": LONGITUDE,
            "daily": [
                "temperature_2m_max",
                "temperature_2m_min",
                "precipitation_sum",
                "windspeed_10m_max",
                "weathercode",
            ],
            "timezone": "America/Sao_Paulo",
            "forecast_days": 7,
        }

        response = requests.get(url, params=params, timeout=15)
        response.raise_for_status()

        data = response.json()
        print(f"[extract] Successfully fetched data for {CITY}.")
        print(f"[extract] Forecast dates: {data['daily']['time']}")
        return data

    # ── Task 2: Validate ───────────────────────────────────────────────────────

    @task()
    def validate(raw_data: dict) -> bool:
        """
        Checks that the API response contains the expected keys and
        a non-empty list of dates. Pushes a boolean flag via XCom.
        """
        daily = raw_data.get("daily", {})
        dates = daily.get("time", [])

        if not dates:
            print("[validate] WARNING: No forecast dates found in response.")
            return False

        required_keys = [
            "temperature_2m_max",
            "temperature_2m_min",
            "precipitation_sum",
            "windspeed_10m_max",
            "weathercode",
        ]
        missing = [k for k in required_keys if k not in daily]
        if missing:
            print(f"[validate] WARNING: Missing keys: {missing}")
            return False

        print(f"[validate] Data is valid. {len(dates)} records found.")
        return True

    # ── Task 3: Branch ─────────────────────────────────────────────────────────

    def choose_branch(is_valid: bool, **kwargs) -> str:
        """
        Routes the pipeline:
          - valid data   → transform
          - invalid data → skip_load
        """
        ti = kwargs["ti"]
        # BranchPythonOperator needs the flag from the upstream XCom
        flag = ti.xcom_pull(task_ids="validate")
        return "transform" if flag else "skip_load"

    branch = BranchPythonOperator(
        task_id="branch",
        python_callable=choose_branch,
    )

    # ── Task 4a: Transform ─────────────────────────────────────────────────────

    @task()
    def transform(raw_data: dict) -> str:
        """
        Converts raw API JSON into a tidy pandas DataFrame and serialises
        it to JSON so it can be passed through XCom (Parquet not XCom-friendly).

        Transformations applied:
          - Parse date column to datetime
          - Rename columns to snake_case descriptive names
          - Compute temperature range (max - min)
          - Map WMO weather code to a human-readable label
          - Round float columns to 2 decimal places
          - Add metadata columns (city, ingestion_ts)
        """
        daily = raw_data["daily"]
        df = pd.DataFrame(daily)

        # Rename columns
        df = df.rename(
            columns={
                "time": "date",
                "temperature_2m_max": "temp_max_c",
                "temperature_2m_min": "temp_min_c",
                "precipitation_sum": "precipitation_mm",
                "windspeed_10m_max": "windspeed_max_kmh",
                "weathercode": "wmo_code",
            }
        )

        # Parse date
        df["date"] = pd.to_datetime(df["date"])

        # Derived column: temperature range
        df["temp_range_c"] = (df["temp_max_c"] - df["temp_min_c"]).round(2)

        # Map WMO codes to labels (subset of the WMO 4677 standard)
        WMO_LABELS = {
            0: "Clear sky",
            1: "Mainly clear",
            2: "Partly cloudy",
            3: "Overcast",
            45: "Foggy",
            48: "Depositing rime fog",
            51: "Light drizzle",
            53: "Moderate drizzle",
            55: "Dense drizzle",
            61: "Slight rain",
            63: "Moderate rain",
            65: "Heavy rain",
            71: "Slight snow",
            73: "Moderate snow",
            75: "Heavy snow",
            80: "Slight showers",
            81: "Moderate showers",
            82: "Violent showers",
            95: "Thunderstorm",
            99: "Thunderstorm with hail",
        }
        df["weather_label"] = df["wmo_code"].map(WMO_LABELS).fillna("Unknown")

        # Round floats
        float_cols = ["temp_max_c", "temp_min_c", "precipitation_mm", "windspeed_max_kmh"]
        df[float_cols] = df[float_cols].round(2)

        # Metadata
        df["city"] = CITY
        df["ingestion_ts"] = datetime.utcnow().isoformat()

        print(f"[transform] Transformed {len(df)} records.")
        print(df.to_string(index=False))

        return df.to_json(orient="records", date_format="iso")

    # ── Task 4b: Skip ──────────────────────────────────────────────────────────

    @task()
    def skip_load():
        """Placeholder task executed when validation fails — no data is loaded."""
        print("[skip_load] Validation failed. Skipping load step.")

    # ── Task 5: Load ───────────────────────────────────────────────────────────

    @task()
    def load(transformed_json: str):
        """
        Writes the transformed DataFrame to a timestamped Parquet file inside
        data/weather/. Creates the directory if it doesn't exist.

        Output path:
            data/weather/weather_<YYYYMMDD_HHMMSS>.parquet
        """
        os.makedirs(OUTPUT_DIR, exist_ok=True)

        df = pd.read_json(transformed_json, orient="records")
        df["date"] = pd.to_datetime(df["date"])

        timestamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        filename = f"weather_{timestamp}.parquet"
        filepath = os.path.join(OUTPUT_DIR, filename)

        df.to_parquet(filepath, index=False)
        print(f"[load] Saved {len(df)} records to: {filepath}")

    # ── Wire up tasks ──────────────────────────────────────────────────────────

    raw = extract()
    is_valid = validate(raw)
    transformed = transform(raw)
    loaded = load(transformed)
    skipped = skip_load()

    # Dependencies
    raw >> is_valid >> branch
    branch >> transformed >> loaded
    branch >> skipped


# Instantiate the DAG
weather_etl_pipeline()
