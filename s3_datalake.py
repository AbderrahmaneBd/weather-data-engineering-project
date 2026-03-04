import boto3   

# start the connexion
s3= boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id="admin",
    aws_secret_access_key="password123"
)

# create the buckets
bucket_name   = ["raw","transform","golden"]

# ── Créer le bucket s'il n'existe pas ───────────────────────
def create_bucket_if_not_exists(bucket_name):
    existing = [b["Name"] for b in s3.list_buckets()["Buckets"]]
    if bucket_name not in existing:
        s3.create_bucket(Bucket=bucket_name)
        print(f"Bucket '{bucket_name}' created.")
    else:
        print(f"Bucket '{bucket_name}' already exist.")

for bucket in bucket_name:
    create_bucket_if_not_exists(bucket)

