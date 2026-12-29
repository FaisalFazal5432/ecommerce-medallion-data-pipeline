
import boto3
from pathlib import Path

# S3 configuration
BUCKET_NAME = "ecommerce-medallion-264811213456-ap-southeast-2"
AWS_REGION = "ap-southeast-2"

# Local raw data directory
RAW_DATA_DIR = Path("data/raw")

# Connect to AWS S3
s3 = boto3.client("s3", region_name=AWS_REGION)

# Map dataset filenames to S3 folders
DATASET_FOLDERS = {
    "olist_customers_dataset.csv": "customers",
    "olist_geolocation_dataset.csv": "geolocation",
    "olist_order_items_dataset.csv": "order_items",
    "olist_order_payments_dataset.csv": "order_payments",
    "olist_order_reviews_dataset.csv": "order_reviews",
    "olist_orders_dataset.csv": "orders",
    "olist_products_dataset.csv": "products",
    "olist_sellers_dataset.csv": "sellers",
    "product_category_name_translation.csv": "product_category_name_translation"
}


def upload_to_bronze():

    for filename, folder in DATASET_FOLDERS.items():

        local_file = RAW_DATA_DIR / filename

        if not local_file.exists():
            print(f"FILE NOT FOUND: {filename}")
            continue

        s3_key = f"bronze/{folder}/{filename}"

        try:
            s3.upload_file(
                str(local_file),
                BUCKET_NAME,
                s3_key
            )

            print(f"SUCCESS: {filename} uploaded to s3://{BUCKET_NAME}/{s3_key}")

        except Exception as error:
            print(f"FAILED: {filename} - {error}")


if __name__ == "__main__":
    upload_to_bronze()
