
from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


# ==================================================
# CONFIGURATION
# ==================================================

SCRIPTS_DIR = "/opt/airflow/scripts"

default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


# ==================================================
# HELPER FUNCTION
# ==================================================

def create_script_task(task_id, script_path):
    return BashOperator(
        task_id=task_id,
        bash_command=f"python {SCRIPTS_DIR}/{script_path}",
    )


# ==================================================
# DAG DEFINITION
# ==================================================

with DAG(
    dag_id="ecommerce_medallion_pipeline",
    description="End-to-end Ecommerce Medallion Data Pipeline",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    tags=["ecommerce", "pyspark", "medallion", "aws"],
) as dag:

    # ==================================================
    # 1. BRONZE LAYER
    # ==================================================

    download_bronze = create_script_task(
        "download_bronze",
        "ingestion/download_bronze.py",
    )

    # ==================================================
    # 2. SILVER TRANSFORMATIONS
    # ==================================================

    silver_transform_scripts = {
        "customers": "silver/silver_transformation.py",
        "orders": "silver/orders_transformation.py",
        "order_items": "silver/order_items_transformation.py",
        "payments": "silver/payments_transformation.py",
        "reviews": "silver/reviews_transformation.py",
        "products": "silver/products_transformation.py",
        "sellers": "silver/sellers_transformation.py",
        "geolocation": "silver/geolocation_transformation.py",
        "category_translation": "silver/category_translation_transformation.py",
    }

    silver_transform_tasks = {
        name: create_script_task(
            f"transform_{name}",
            script,
        )
        for name, script in silver_transform_scripts.items()
    }

    # Bronze download must finish before Silver transformations
    download_bronze >> list(silver_transform_tasks.values())

    # ==================================================
    # 3. SILVER UPLOADS
    # ==================================================

    silver_upload_scripts = {
        "customers": "silver/upload_silver.py",
        "orders": "silver/upload_orders_silver.py",
        "order_items": "silver/upload_order_items_silver.py",
        "payments": "silver/upload_payments_silver.py",
        "reviews": "silver/upload_reviews_silver.py",
        "products": "silver/upload_products_silver.py",
        "sellers": "silver/upload_sellers_silver.py",
        "geolocation": "silver/upload_geolocation_silver.py",
        "category_translation": "silver/upload_category_translation_silver.py",
    }

    silver_upload_tasks = {
        name: create_script_task(
            f"upload_silver_{name}",
            script,
        )
        for name, script in silver_upload_scripts.items()
    }

    # Each Silver transformation must finish before its upload
    for name in silver_transform_tasks:
        silver_transform_tasks[name] >> silver_upload_tasks[name]

    # ==================================================
    # 4. GOLD DIMENSIONS
    # ==================================================

    gold_dimension_scripts = {
        "dim_customers": "gold/dim_customers.py",
        "dim_products": "gold/dim_products.py",
        "dim_sellers": "gold/dim_sellers.py",
        "dim_geolocation": "gold/dim_geolocation.py",
        "dim_date": "gold/dim_date.py",
    }

    gold_dimension_tasks = {
        name: create_script_task(
            name,
            script,
        )
        for name, script in gold_dimension_scripts.items()
    }

    # All Silver uploads must finish before Gold dimensions
    for silver_task in silver_upload_tasks.values():
        for dimension_task in gold_dimension_tasks.values():
            silver_task >> dimension_task

    # ==================================================
    # 5. GOLD FACT TABLES
    # ==================================================

    fact_orders = create_script_task(
        "fact_orders",
        "gold/fact_orders.py",
    )

    fact_order_items = create_script_task(
        "fact_order_items",
        "gold/fact_order_items.py",
    )

    fact_payments = create_script_task(
        "fact_payments",
        "gold/fact_payments.py",
    )

    fact_reviews = create_script_task(
        "fact_reviews",
        "gold/fact_reviews.py",
    )

    # Fact orders dependencies
    [
        gold_dimension_tasks["dim_customers"],
        gold_dimension_tasks["dim_date"],
        silver_transform_tasks["orders"],
    ] >> fact_orders

    # Fact order items dependencies
    [
        fact_orders,
        gold_dimension_tasks["dim_products"],
        gold_dimension_tasks["dim_sellers"],
        gold_dimension_tasks["dim_date"],
        silver_transform_tasks["order_items"],
    ] >> fact_order_items

    # Fact payments dependencies
    [
        fact_orders,
        silver_transform_tasks["payments"],
    ] >> fact_payments

    # Fact reviews dependencies
    [
        fact_orders,
        silver_transform_tasks["reviews"],
    ] >> fact_reviews

    gold_fact_tasks = {
        "fact_orders": fact_orders,
        "fact_order_items": fact_order_items,
        "fact_payments": fact_payments,
        "fact_reviews": fact_reviews,
    }

    # ==================================================
    # 6. GOLD SUMMARY TABLES
    # ==================================================

    monthly_sales = create_script_task(
        "monthly_sales",
        "gold/monthly_sales.py",
    )

    category_performance = create_script_task(
        "category_performance",
        "gold/category_performance.py",
    )

    seller_performance = create_script_task(
        "seller_performance",
        "gold/seller_performance.py",
    )

    customer_behavior = create_script_task(
        "customer_behavior",
        "gold/customer_behavior.py",
    )

    gold_summary_tasks = {
        "monthly_sales": monthly_sales,
        "category_performance": category_performance,
        "seller_performance": seller_performance,
        "customer_behavior": customer_behavior,
    }

    # Monthly sales dependencies
    [
        fact_orders,
        fact_order_items,
        gold_dimension_tasks["dim_date"],
    ] >> monthly_sales

    # Category performance dependencies
    [
        fact_orders,
        fact_order_items,
        gold_dimension_tasks["dim_products"],
    ] >> category_performance

    # Seller performance dependencies
    [
        fact_orders,
        fact_order_items,
        gold_dimension_tasks["dim_sellers"],
    ] >> seller_performance

    # Customer behavior dependencies
    [
        fact_orders,
        fact_order_items,
        gold_dimension_tasks["dim_customers"],
    ] >> customer_behavior

    # ==================================================
    # 7. GOLD UPLOADS
    # ==================================================

    gold_upload_scripts = {
        "dim_customers": "gold/upload_dim_customers.py",
        "dim_products": "gold/upload_dim_products.py",
        "dim_sellers": "gold/upload_dim_sellers.py",
        "dim_geolocation": "gold/upload_dim_geolocation.py",
        "dim_date": "gold/upload_dim_date.py",

        "fact_orders": "gold/upload_fact_orders.py",
        "fact_order_items": "gold/upload_fact_order_items.py",
        "fact_payments": "gold/upload_fact_payments.py",
        "fact_reviews": "gold/upload_fact_reviews.py",

        "monthly_sales": "gold/upload_monthly_sales.py",
        "category_performance": "gold/upload_category_performance.py",
        "seller_performance": "gold/upload_seller_performance.py",
        "customer_behavior": "gold/upload_customer_behavior.py",
    }

    gold_upload_tasks = {
        name: create_script_task(
            f"upload_gold_{name}",
            script,
        )
        for name, script in gold_upload_scripts.items()
    }

    # Each Gold dimension must finish before its upload
    for name, task in gold_dimension_tasks.items():
        task >> gold_upload_tasks[name]

    # Each Gold fact must finish before its upload
    for name, task in gold_fact_tasks.items():
        task >> gold_upload_tasks[name]

    # Each Gold summary must finish before its upload
    for name, task in gold_summary_tasks.items():
        task >> gold_upload_tasks[name]

    # ==================================================
    # 8. FINAL DATA QUALITY VALIDATION
    # ==================================================

    validate_pipeline = create_script_task(
        "validate_pipeline",
        "validation/validate_pipeline.py",
    )

    # Validation starts only after all Gold uploads finish
    list(gold_upload_tasks.values()) >> validate_pipeline
