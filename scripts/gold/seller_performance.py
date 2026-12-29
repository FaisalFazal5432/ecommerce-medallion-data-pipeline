
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("SellerPerformance")
    .getOrCreate()
)


# Read Gold tables
items = spark.read.parquet(
    "/opt/airflow/data/gold/fact_order_items"
)

orders = spark.read.parquet(
    "/opt/airflow/data/gold/fact_orders"
)

sellers = spark.read.parquet(
    "/opt/airflow/data/gold/dim_sellers"
)


# Keep delivered orders only
delivered_orders = (
    orders
    .filter(F.col("order_status") == "delivered")
    .select("order_id")
)


# Join items with delivered orders
delivered_items = items.join(
    delivered_orders,
    on="order_id",
    how="inner"
)


# Add seller details
seller_items = delivered_items.join(
    sellers.select(
        "seller_key",
        "seller_id",
        "seller_city",
        "seller_state"
    ),
    on="seller_key",
    how="left"
)


# Aggregate seller performance
seller_performance = (
    seller_items
    .groupBy(
        "seller_key",
        "seller_id",
        "seller_city",
        "seller_state"
    )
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
OUTPUT_PATH = "/opt/airflow/data/gold/seller_performance"

(
    seller_performance
    .write
    .mode("overwrite")
    .parquet(OUTPUT_PATH)
)


print("Seller performance transformation completed!")
print("Total sellers:", seller_performance.count())

seller_performance.show(10, truncate=False)

spark.stop()
