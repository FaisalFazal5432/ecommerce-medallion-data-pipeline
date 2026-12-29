
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    countDistinct,
    sum,
    round
)

spark = SparkSession.builder \
    .appName("GoldMonthlySales") \
    .getOrCreate()

# Read Gold fact tables
order_items = spark.read.parquet(
    "/opt/airflow/data/gold/fact_order_items"
)

orders = spark.read.parquet(
    "/opt/airflow/data/gold/fact_orders"
)

# Read date dimension
dates = spark.read.parquet(
    "/opt/airflow/data/gold/dim_date"
)

# Keep only delivered orders
delivered_orders = orders.filter(
    col("order_status") == "delivered"
).select("order_id")

# Join order items with delivered orders
sales = order_items.join(
    delivered_orders,
    on="order_id",
    how="inner"
)

# Join date dimension
sales = sales.join(
    dates.select(
        col("date_key").alias("purchase_date_key"),
        "year",
        "month",
        "month_name"
    ),
    on="purchase_date_key",
    how="inner"
)

# Aggregate monthly sales
monthly_sales = sales.groupBy(
    "year",
    "month",
    "month_name"
).agg(
    countDistinct("order_id").alias("total_orders"),
    count("*").alias("total_items"),
    round(sum("price"), 2).alias("total_product_price"),
    round(sum("freight_value"), 2).alias("total_freight"),
    round(
        sum(col("price") + col("freight_value")), 2
    ).alias("total_sales")
)

# Calculate average order value
monthly_sales = monthly_sales.withColumn(
    "average_order_value",
    round(
        col("total_sales") / col("total_orders"), 2
    )
).orderBy("year", "month")

# Save Gold output
output_path = "/opt/airflow/data/gold/monthly_sales"

monthly_sales.write \
    .mode("overwrite") \
    .parquet(output_path)

print("Monthly Sales transformation completed!")
print("Total months:", monthly_sales.count())

monthly_sales.show(50, truncate=False)

spark.stop()
