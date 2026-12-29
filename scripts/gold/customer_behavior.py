
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("CustomerBehavior")
    .getOrCreate()
)


# Read Gold tables
orders = spark.read.parquet(
    "/opt/airflow/data/gold/fact_orders"
)

items = spark.read.parquet(
    "/opt/airflow/data/gold/fact_order_items"
)

customers = spark.read.parquet(
    "/opt/airflow/data/gold/dim_customers"
)


# Keep delivered orders only
delivered_orders = (
    orders
    .filter(F.col("order_status") == "delivered")
    .select(
        "order_id",
        "customer_key",
        "purchase_date_key"
    )
)


# Join order items to delivered orders
delivered_items = items.join(
    delivered_orders.select("order_id"),
    on="order_id",
    how="inner"
)


# Aggregate customer order information
customer_orders = (
    delivered_orders
    .groupBy("customer_key")
    .agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.min("purchase_date_key").alias("first_purchase_date_key"),
        F.max("purchase_date_key").alias("last_purchase_date_key")
    )
)


# Aggregate customer item and spending information
customer_spending = (
    delivered_items
    .groupBy("customer_key")
    .agg(
        F.count("*").alias("total_items_purchased"),
        F.round(
            F.sum(F.col("price") + F.col("freight_value")), 2
        ).alias("total_spent")
    )
)


# Combine customer metrics
customer_behavior = (
    customer_orders
    .join(customer_spending, on="customer_key", how="inner")
    .join(
        customers.select(
            "customer_key",
            "customer_unique_id",
            "customer_city",
            "customer_state"
        ),
        on="customer_key",
        how="left"
    )
)


# Calculate average order value
customer_behavior = (
    customer_behavior
    .withColumn(
        "average_order_value",
        F.round(
            F.col("total_spent") / F.col("total_orders"), 2
        )
    )
)


# Convert date keys into actual dates
customer_behavior = (
    customer_behavior
    .withColumn(
        "first_purchase_date",
        F.to_date(
            F.col("first_purchase_date_key").cast("string"),
            "yyyyMMdd"
        )
    )
    .withColumn(
        "last_purchase_date",
        F.to_date(
            F.col("last_purchase_date_key").cast("string"),
            "yyyyMMdd"
        )
    )
    .drop("first_purchase_date_key", "last_purchase_date_key")
    .select(
        "customer_key",
        "customer_unique_id",
        "customer_city",
        "customer_state",
        "total_orders",
        "total_items_purchased",
        "total_spent",
        "average_order_value",
        "first_purchase_date",
        "last_purchase_date"
    )
    .orderBy(F.desc("total_spent"))
)


# Save as Parquet
OUTPUT_PATH = "/opt/airflow/data/gold/customer_behavior"

(
    customer_behavior
    .write
    .mode("overwrite")
    .parquet(OUTPUT_PATH)
)


print("Customer behavior transformation completed!")
print("Total customers:", customer_behavior.count())

customer_behavior.show(10, truncate=False)

spark.stop()
