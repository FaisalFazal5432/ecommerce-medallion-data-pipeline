
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("CategoryPerformance")
    .getOrCreate()
)


# Read Gold tables
items = spark.read.parquet(
    "/opt/airflow/data/gold/fact_order_items"
)

orders = spark.read.parquet(
    "/opt/airflow/data/gold/fact_orders"
)

products = spark.read.parquet(
    "/opt/airflow/data/gold/dim_products"
)


# Keep delivered orders only
delivered_orders = (
    orders
    .filter(F.col("order_status") == "delivered")
    .select("order_id")
)


# Join order items with delivered orders
delivered_items = items.join(
    delivered_orders,
    on="order_id",
    how="inner"
)


# Add product category information
category_items = delivered_items.join(
    products.select(
        "product_key",
        "product_category_name_english"
    ),
    on="product_key",
    how="left"
)


# Aggregate category performance
category_performance = (
    category_items
    .groupBy("product_category_name_english")
    .agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.count("*").alias("total_items_sold"),
        F.round(F.sum("price"), 2).alias("total_product_price"),
        F.round(F.sum("freight_value"), 2).alias("total_freight"),
        F.round(
            F.sum(F.col("price") + F.col("freight_value")), 2
        ).alias("total_sales"),
        F.round(F.avg("price"), 2).alias("average_item_price")
    )
    .orderBy(F.desc("total_sales"))
)


# Save as Parquet
OUTPUT_PATH = "/opt/airflow/data/gold/category_performance"

(
    category_performance
    .write
    .mode("overwrite")
    .parquet(OUTPUT_PATH)
)


print("Category performance transformation completed!")
print("Total categories:", category_performance.count())

category_performance.show(10, truncate=False)

spark.stop()
