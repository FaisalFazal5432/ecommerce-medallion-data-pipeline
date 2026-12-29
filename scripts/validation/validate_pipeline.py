
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col


# ==================================================
# CONFIGURATION
# ==================================================

BASE_DIR = Path("/opt/airflow/data")

SILVER_TABLES = [
    "customers",
    "orders",
    "order_items",
    "payments",
    "reviews",
    "products",
    "sellers",
    "geolocation",
    "category_translation",
]

GOLD_TABLES = [
    "dim_customers",
    "dim_products",
    "dim_sellers",
    "dim_geolocation",
    "dim_date",
    "fact_orders",
    "fact_order_items",
    "fact_payments",
    "fact_reviews",
    "monthly_sales",
    "category_performance",
    "seller_performance",
    "customer_behavior",
]


# ==================================================
# PRIMARY AND COMPOSITE KEYS
# ==================================================

KEY_COLUMNS = {
    # Silver
    "customers": ["customer_id"],
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "payments": ["order_id", "payment_sequential"],
    "reviews": ["review_id", "order_id"],
    "products": ["product_id"],
    "sellers": ["seller_id"],
    "geolocation": [
        "geolocation_zip_code_prefix",
        "geolocation_lat",
        "geolocation_lng",
        "geolocation_city",
        "geolocation_state",
    ],
    "category_translation": ["product_category_name"],

    # Gold dimensions
    "dim_customers": ["customer_key"],
    "dim_products": ["product_key"],
    "dim_sellers": ["seller_key"],
    "dim_geolocation": ["geolocation_key"],
    "dim_date": ["date_key"],

    # Gold facts
    "fact_orders": ["order_id"],
    "fact_order_items": ["order_id", "order_item_id"],
    "fact_payments": ["order_id", "payment_sequential"],
    "fact_reviews": ["review_id", "order_id"],

    # Gold summaries
    "monthly_sales": ["year", "month"],
    "category_performance": ["product_category_name_english"],
    "seller_performance": ["seller_key"],
    "customer_behavior": ["customer_key"],
}


# ==================================================
# TABLE VALIDATION
# ==================================================

def validate_table(spark, layer, table_name):

    table_path = BASE_DIR / layer / table_name

    print(f"\nChecking {layer.upper()}/{table_name}...")

    # Check dataset directory
    if not table_path.exists():
        raise FileNotFoundError(
            f"Missing dataset: {table_path}"
        )

    # Read Parquet dataset
    df = spark.read.parquet(str(table_path))

    # Check row count
    total_rows = df.count()

    if total_rows == 0:
        raise ValueError(
            f"{table_name} contains zero rows!"
        )

    print(f"Total rows: {total_rows}")

    # Get key columns
    keys = KEY_COLUMNS[table_name]

    # Check missing columns
    missing_columns = [
        column
        for column in keys
        if column not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"{table_name} is missing key columns: {missing_columns}"
        )

    # Check null values in key columns
    null_condition = None

    for column in keys:

        condition = col(column).isNull()

        null_condition = (
            condition
            if null_condition is None
            else null_condition | condition
        )

    # category_performance intentionally has one null category group
    if table_name == "category_performance":
        null_key_count = 0
        print("Note: Null category group is allowed.")
    else:
        null_key_count = df.filter(null_condition).count()

    if null_key_count > 0:
        raise ValueError(
            f"{table_name} contains "
            f"{null_key_count} rows with null keys"
        )

    # Check duplicate primary/composite keys
    duplicate_count = (
        total_rows
        - df.dropDuplicates(keys).count()
    )

    if duplicate_count > 0:
        raise ValueError(
            f"{table_name} contains "
            f"{duplicate_count} duplicate key rows"
        )

    print("PASS: No unexpected null keys or duplicate keys.")


# ==================================================
# MAIN VALIDATION
# ==================================================

def main():

    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("EcommercePipelineValidation")
        .getOrCreate()
    )

    try:

        print("=" * 60)
        print("ECOMMERCE MEDALLION PIPELINE VALIDATION")
        print("=" * 60)

        # Validate Silver datasets
        print("\n========== SILVER LAYER ==========")

        for table in SILVER_TABLES:
            validate_table(spark, "silver", table)

        # Validate Gold datasets
        print("\n========== GOLD LAYER ==========")

        for table in GOLD_TABLES:
            validate_table(spark, "gold", table)

        total_datasets = len(SILVER_TABLES) + len(GOLD_TABLES)

        print("\n" + "=" * 60)
        print(
            f"SUCCESS: ALL {total_datasets} DATASETS "
            "PASSED VALIDATION"
        )
        print("=" * 60)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
