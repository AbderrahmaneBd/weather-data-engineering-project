import boto3
import requests
import json
from datetime import datetime

# ── MinIO Connection ─────────────────────────────────────────
s3 = boto3.client(
    "s3",
    endpoint_url="http://minio:9000",
    aws_access_key_id="admin",
    aws_secret_access_key="password123"
)

BUCKET_RAW = "raw"

# ── Fetch weather data from Open-Meteo API ───────────────────
def fetch_weather_data():
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": 48.8566,        # Paris
        "longitude": 2.3522,
        "hourly": "temperature_2m,precipitation,windspeed_10m",
        "forecast_days": 1
    }
    response = requests.get(url, params=params)
    response.raise_for_status()
    print("Weather data fetched successfully.")
    return response.json()

# ── Store raw JSON in the raw layer ─────────────────────────
def store_raw(data):
    timestamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
    file_name = f"weather/paris/{timestamp}.json"

    s3.put_object(
        Bucket=BUCKET_RAW,
        Key=file_name,
        Body=json.dumps(data, indent=2),
        ContentType="application/json"
    )
    print(f"File stored in raw layer : {file_name}")

# ── Main pipeline ────────────────────────────────────────────
if __name__ == "__main__":
    data = fetch_weather_data()
    store_raw(data)
    print("Ingestion complete")