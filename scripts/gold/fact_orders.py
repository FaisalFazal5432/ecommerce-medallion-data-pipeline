
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, date_format, regexp_replace, to_date

ORDERS_PATH = "/opt/airflow/data/silver/orders"
CUSTOMERS_PATH = "/opt/airflow/data/gold/dim_customers"
DATE_PATH = "/opt/airflow/data/gold/dim_date"

OUTPUT_PATH = "/opt/airflow/data/gold/fact_orders"


def main():

    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("GoldFactOrders")
        .getOrCreate()
    )

    print("Reading source datasets...")

    orders = spark.read.parquet(ORDERS_PATH)
    customers = spark.read.parquet(CUSTOMERS_PATH)
    dates = spark.read.parquet(DATE_PATH)

    print("Orders:", orders.count())
    print("Customers:", customers.count())
    print("Dates:", dates.count())

    # Select customer dimension keys
    customer_lookup = customers.select(
        "customer_id",
        "customer_key"
    )

    # Select date dimension keys
    date_lookup = dates.select(
        col("full_date"),
        col("date_key")
    )

    # Join orders with customer dimension
    print("Joining customer dimension...")

    fact = orders.join(
        customer_lookup,
        on="customer_id",
        how="left"
    )

    # Map each order timestamp to its corresponding date key
    date_columns = {
        "order_purchase_timestamp": "purchase_date_key",
        "order_approved_at": "approved_date_key",
        "order_delivered_carrier_date": "delivered_carrier_date_key",
        "order_delivered_customer_date": "delivered_customer_date_key",
        "order_estimated_delivery_date": "estimated_delivery_date_key"
    }

    for timestamp_column, key_column in date_columns.items():

        date_fact = date_lookup.select(
            col("full_date").alias("lookup_date"),
            col("date_key").alias(key_column)
        )

        fact = fact.join(
            date_fact,
            to_date(col(timestamp_column)) == col("lookup_date"),
            how="left"
        ).drop("lookup_date")

    # Select final fact table columns
    fact_orders = fact.select(
        "order_id",
        "customer_key",
        "purchase_date_key",
        "approved_date_key",
        "delivered_carrier_date_key",
        "delivered_customer_date_key",
        "estimated_delivery_date_key",
        "order_status"
    )

    print("Final fact table rows:", fact_orders.count())

    print("Fact table schema:")
    fact_orders.printSchema()

    print("Sample records:")
    fact_orders.show(10, truncate=False)

    # Save Gold fact table
    fact_orders.write.mode("overwrite").option(
        "compression", "snappy"
    ).parquet(OUTPUT_PATH)

    print("fact_orders created successfully!")
    print("Output:", OUTPUT_PATH)

    spark.stop()


if __name__ == "__main__":
    main()
