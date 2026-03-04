import boto3
import pandas as pd
import json
import io
from datetime import datetime

# ── Connexion MinIO ──────────────────────────────────────────
s3 = boto3.client(
    "s3",
    endpoint_url="http://minio:9000",
    aws_access_key_id="admin",
    aws_secret_access_key="password123"
)

BUCKET_RAW    = "raw"
BUCKET_TRANSFORM = "transform"

# ── Get the last JSON from raw layer ────────────────
def get_latest_raw_file():
    response = s3.list_objects_v2(Bucket=BUCKET_RAW, Prefix="weather/paris/")
    files = response.get("Contents", [])

    if not files:
        raise Exception("There is no file in raw layer.")

    # Get the last file 
    latest = max(files, key=lambda x: x["LastModified"])
    print(f"file found : {latest['Key']}")
    return latest["Key"]

# ── Read le JSON depuis MinIO ────────────────────────────────
def read_json_from_raw(file_key):
    obj = s3.get_object(Bucket=BUCKET_RAW, Key=file_key)
    content = obj["Body"].read().decode("utf-8")
    return json.loads(content)

# ── Transform JSON → DataFrame ─────────────────────────────
def transform_to_dataframe(data):
    hourly = data["hourly"]

    df = pd.DataFrame({
        "timestamp":       hourly["time"],
        "temperature_c":   hourly["temperature_2m"],
        "precipitation_mm": hourly["precipitation"],
        "windspeed_kmh":   hourly["windspeed_10m"]
    })

    # Convert timestamp to datetime
    df["timestamp"] = pd.to_datetime(df["timestamp"])

    # add metadata
    df["city"]           = "Paris"
    df["latitude"]       = data["latitude"]
    df["longitude"]      = data["longitude"]
    df["ingested_at"]    = datetime.now()

    print(f"DataFrame created : {len(df)} lines, {len(df.columns)} columns")
    print(df.head())
    return df

# ── store data in transform layer ──────────────
def store_parquet(df):
    timestamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
    file_name = f"weather/paris/{timestamp}.parquet"

    # create the parquet file in memory
    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False, engine="pyarrow")
    buffer.seek(0)

    s3.put_object(
        Bucket=BUCKET_TRANSFORM,
        Key=file_name,
        Body=buffer.getvalue(),
        ContentType="application/octet-stream"
    )
    print(f"Parquet file stored in transform : {file_name}")

# ── Pipeline execution ───────────────────────────────────────
if __name__ == "__main__":
    file_key = get_latest_raw_file()
    data     = read_json_from_raw(file_key)
    df       = transform_to_dataframe(data)
    store_parquet(df)
    print("Transformation is done")

