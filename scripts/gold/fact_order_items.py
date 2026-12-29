
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date

ITEMS_PATH = "/opt/airflow/data/silver/order_items"
ORDERS_PATH = "/opt/airflow/data/gold/fact_orders"
PRODUCTS_PATH = "/opt/airflow/data/gold/dim_products"
SELLERS_PATH = "/opt/airflow/data/gold/dim_sellers"
DATES_PATH = "/opt/airflow/data/gold/dim_date"

OUTPUT_PATH = "/opt/airflow/data/gold/fact_order_items"


def main():

    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("GoldFactOrderItems")
        .getOrCreate()
    )

    print("Reading source datasets...")

    items = spark.read.parquet(ITEMS_PATH)
    orders = spark.read.parquet(ORDERS_PATH)
    products = spark.read.parquet(PRODUCTS_PATH)
    sellers = spark.read.parquet(SELLERS_PATH)
    dates = spark.read.parquet(DATES_PATH)

    print("Order items:", items.count())

    # Lookup customer and purchase date keys
    order_lookup = orders.select(
        "order_id",
        "customer_key",
        "purchase_date_key"
    )

    # Lookup product surrogate keys
    product_lookup = products.select(
        "product_id",
        "product_key"
    )

    # Lookup seller surrogate keys
    seller_lookup = sellers.select(
        "seller_id",
        "seller_key"
    )

    # Lookup calendar date keys
    date_lookup = dates.select(
        col("full_date"),
        col("date_key")
    )

    print("Joining order dimension keys...")

    fact = items.join(
        order_lookup,
        on="order_id",
        how="left"
    )

    print("Joining product dimension...")

    fact = fact.join(
        product_lookup,
        on="product_id",
        how="left"
    )

    print("Joining seller dimension...")

    fact = fact.join(
        seller_lookup,
        on="seller_id",
        how="left"
    )

    print("Joining shipping date dimension...")

    shipping_dates = date_lookup.select(
        col("full_date").alias("shipping_date"),
        col("date_key").alias("shipping_limit_date_key")
    )

    fact = fact.join(
        shipping_dates,
        to_date(col("shipping_limit_date")) == col("shipping_date"),
        how="left"
    ).drop("shipping_date")

    # Select final fact table columns
    fact_order_items = fact.select(
        "order_id",
        "order_item_id",
        "customer_key",
        "product_key",
        "seller_key",
        "purchase_date_key",
        "shipping_limit_date_key",
        "price",
        "freight_value"
    )

    print("Final fact rows:", fact_order_items.count())

    print("Schema:")
    fact_order_items.printSchema()

    print("Sample records:")
    fact_order_items.show(10, truncate=False)

    fact_order_items.write.mode("overwrite").option(
        "compression", "snappy"
    ).parquet(OUTPUT_PATH)

    print("fact_order_items created successfully!")
    print("Output:", OUTPUT_PATH)

    spark.stop()


if __name__ == "__main__":
    main()
