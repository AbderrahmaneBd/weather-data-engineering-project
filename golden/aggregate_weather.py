import boto3
import pandas as pd
import io
from datetime import datetime

# ── MinIO Connection ─────────────────────────────────────────
s3 = boto3.client(
    "s3",
    endpoint_url="http://minio:9000",
    aws_access_key_id="admin",
    aws_secret_access_key="password123"
)

BUCKET_TRANSFORM = "transform"
BUCKET_GOLDEN    = "golden"

# ── Get the latest Parquet file from the transform layer ─────
def get_latest_transform_file():
    response = s3.list_objects_v2(Bucket=BUCKET_TRANSFORM, Prefix="weather/paris/")
    files = response.get("Contents", [])

    if not files:
        raise Exception("No files found in the transform layer.")

    latest = max(files, key=lambda x: x["LastModified"])
    print(f"Latest file found in transform layer : {latest['Key']}")
    return latest["Key"]

# ── Read Parquet file from MinIO ─────────────────────────────
def read_parquet_from_transform(file_key):
    obj = s3.get_object(Bucket=BUCKET_TRANSFORM, Key=file_key)
    buffer = io.BytesIO(obj["Body"].read())
    df = pd.read_parquet(buffer, engine="pyarrow")
    print(f"Data loaded : {len(df)} rows")
    return df

# ── Build aggregations for the golden layer ──────────────────
def transform_to_golden(df):

    # 1. Daily summary
    daily_summary = df.groupby("city").agg(
        avg_temperature_c   = ("temperature_c",    "mean"),
        max_temperature_c   = ("temperature_c",    "max"),
        min_temperature_c   = ("temperature_c",    "min"),
        total_precipitation = ("precipitation_mm", "sum"),
        avg_windspeed_kmh   = ("windspeed_kmh",    "mean"),
    ).reset_index()

    daily_summary["date"]              = datetime.now().strftime("%Y-%m-%d")
    daily_summary["avg_temperature_c"] = daily_summary["avg_temperature_c"].round(2)
    daily_summary["avg_windspeed_kmh"] = daily_summary["avg_windspeed_kmh"].round(2)

    # 2. Summary by time slot (morning / afternoon / evening / night)
    df["hour"] = df["timestamp"].dt.hour

    def get_time_slot(h):
        if 6  <= h < 12: return "morning"
        if 12 <= h < 18: return "afternoon"
        if 18 <= h < 22: return "evening"
        return "night"

    df["time_slot"] = df["hour"].apply(get_time_slot)

    hourly_summary = df.groupby(["city", "time_slot"]).agg(
        avg_temperature_c   = ("temperature_c",    "mean"),
        total_precipitation = ("precipitation_mm", "sum"),
        avg_windspeed_kmh   = ("windspeed_kmh",    "mean"),
    ).reset_index().round(2)

    print("\n── Daily Summary ──────────────────────────────")
    print(daily_summary.to_string(index=False))
    print("\n── Summary by Time Slot ───────────────────────")
    print(hourly_summary.to_string(index=False))

    return daily_summary, hourly_summary

# ── Save aggregations as Parquet in the golden layer ────────
def store_golden(daily_summary, hourly_summary):
    date = datetime.now().strftime("%Y-%m-%d")

    for name, df in [("daily_summary", daily_summary), ("hourly_summary", hourly_summary)]:
        file_name = f"weather/paris/{date}/{name}.parquet"

        buffer = io.BytesIO()
        df.to_parquet(buffer, index=False, engine="pyarrow")
        buffer.seek(0)

        s3.put_object(
            Bucket=BUCKET_GOLDEN,
            Key=file_name,
            Body=buffer.getvalue(),
            ContentType="application/octet-stream"
        )
        print(f"File stored in golden layer : {file_name}")

# ── Main pipeline ────────────────────────────────────────────
if __name__ == "__main__":
    file_key                      = get_latest_transform_file()
    df                            = read_parquet_from_transform(file_key)
    daily_summary, hourly_summary = transform_to_golden(df)
    store_golden(daily_summary, hourly_summary)
    print("\nGolden layer complete ")