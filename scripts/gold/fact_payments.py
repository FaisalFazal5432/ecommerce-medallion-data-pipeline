
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number

spark = SparkSession.builder \
    .appName("GoldFactPayments") \
    .getOrCreate()

# Read Silver payments
payments = spark.read.parquet(
    "/opt/airflow/data/silver/payments"
)

# Read Gold fact_orders
fact_orders = spark.read.parquet(
    "/opt/airflow/data/gold/fact_orders"
)

# Join payments with orders to obtain customer and purchase date keys
fact_payments = payments.join(
    fact_orders.select(
        "order_id",
        "customer_key",
        "purchase_date_key"
    ),
    on="order_id",
    how="inner"
)

# Select fact table columns
fact_payments = fact_payments.select(
    "order_id",
    "payment_sequential",
    "customer_key",
    "purchase_date_key",
    "payment_type",
    "payment_installments",
    "payment_value"
)

# Save as Parquet
output_path = "/opt/airflow/data/gold/fact_payments"

fact_payments.write \
    .mode("overwrite") \
    .parquet(output_path)

print("Fact Payments transformation completed!")
print("Source payment rows:", payments.count())
print("Final fact rows:", fact_payments.count())

fact_payments.printSchema()
fact_payments.show(5, truncate=False)

spark.stop()
