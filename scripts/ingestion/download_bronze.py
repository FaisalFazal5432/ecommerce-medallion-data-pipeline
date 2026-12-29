
import boto3
from pathlib import Path

BUCKET_NAME = "ecommerce-medallion-264811213456-ap-southeast-2"
BRONZE_PREFIX = "bronze/"
LOCAL_DIR = Path("/opt/airflow/data/bronze")

s3 = boto3.client("s3")


def download_bronze_files():
    LOCAL_DIR.mkdir(parents=True, exist_ok=True)

    response = s3.list_objects_v2(
        Bucket=BUCKET_NAME,
        Prefix=BRONZE_PREFIX
    )

    for obj in response.get("Contents", []):
        s3_key = obj["Key"]

        if not s3_key.endswith(".csv"):
            continue

        filename = Path(s3_key).name
        local_file = LOCAL_DIR / filename

        s3.download_file(
            BUCKET_NAME,
            s3_key,
            str(local_file)
        )

        print(f"Downloaded: {filename}")


if __name__ == "__main__":
    download_bronze_files()
    print("Bronze download completed!")
