import boto3
from pathlib import Path
from botocore.exceptions import ClientError

s3 = boto3.client("s3", region_name="us-east-1")
sts = boto3.client("sts")

account_id = sts.get_caller_identity()["Account"]
bucket = f"taobao-dle-{account_id}"

file_path = Path("data/UserBehavior.csv")
object_key = "raw/UserBehavior.csv"
expected_size = 3672347465

if not file_path.exists():
    raise FileNotFoundError("Local dataset not found.")

if file_path.stat().st_size != expected_size:
    raise ValueError("Local file size validation failed.")

try:
    existing = s3.head_object(Bucket=bucket, Key=object_key)
    uploaded = existing["ContentLength"] == expected_size
except ClientError as error:
    if error.response["Error"]["Code"] not in ("404", "NoSuchKey"):
        raise
    uploaded = False

if uploaded:
    print("Dataset already uploaded. Skipping upload.")
else:
    print("Uploading dataset to Amazon S3...")
    s3.upload_file(str(file_path), bucket, object_key)

metadata = s3.head_object(Bucket=bucket, Key=object_key)
actual_size = metadata["ContentLength"]

print(f"Expected bytes: {expected_size}")
print(f"Uploaded bytes: {actual_size}")

if actual_size != expected_size:
    raise ValueError("S3 file size validation failed.")

print("S3 upload validation PASSED.")
print(f"Location: s3://{bucket}/{object_key}")
