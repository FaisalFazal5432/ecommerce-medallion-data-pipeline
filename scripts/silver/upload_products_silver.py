import sys
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS_DIR))

from s3_upload_utils import upload_parquet_dataset


BUCKET_NAME = "ecommerce-medallion-264811213456-ap-southeast-2"

LOCAL_DIR = "/opt/airflow/data/silver/products"

S3_PREFIX = "silver/products/"


def upload_products_silver():

    upload_parquet_dataset(
        bucket_name=BUCKET_NAME,
        local_dir=LOCAL_DIR,
        s3_prefix=S3_PREFIX
    )


if __name__ == "__main__":
    upload_products_silver()