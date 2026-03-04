from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import sys

# ── Add project paths to import our modules ──────────────────
sys.path.insert(0, "/opt/airflow/ingestion")
sys.path.insert(0, "/opt/airflow/transform")
sys.path.insert(0, "/opt/airflow/golden")

from ingestion_weather    import fetch_weather_data, store_raw
from transform_weather import get_latest_raw_file, read_json_from_raw, transform_to_dataframe, store_parquet
from aggregate_weather import get_latest_transform_file, read_parquet_from_transform, transform_to_golden, store_golden

# ── Default DAG arguments ────────────────────────────────────
default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# ── Task functions ───────────────────────────────────────────
def run_ingestion():
    data = fetch_weather_data()
    store_raw(data)
    print("Ingestion complete")

def run_transform():
    file_key = get_latest_raw_file()
    data     = read_json_from_raw(file_key)
    df       = transform_to_dataframe(data)
    store_parquet(df)
    print("Transform complete")

def run_golden():
    file_key                      = get_latest_transform_file()
    df                            = read_parquet_from_transform(file_key)
    daily_summary, hourly_summary = transform_to_golden(df)
    store_golden(daily_summary, hourly_summary)
    print("Golden complete")

# ── DAG definition ───────────────────────────────────────────
with DAG(
    dag_id="weather_pipeline",
    default_args=default_args,
    description="End-to-end weather data pipeline",
    schedule_interval="@hourly",       # Run every hour
    start_date=datetime(2024, 1, 1),
    catchup=False,                     # Don't backfill past runs
    tags=["weather", "data-engineering"]
) as dag:

    task_ingestion = PythonOperator(
        task_id="ingestion",
        python_callable=run_ingestion
    )

    task_transform = PythonOperator(
        task_id="transform",
        python_callable=run_transform
    )

    task_golden = PythonOperator(
        task_id="golden",
        python_callable=run_golden
    )

    # ── Pipeline order ───────────────────────────────────────
    task_ingestion >> task_transform >> task_golden