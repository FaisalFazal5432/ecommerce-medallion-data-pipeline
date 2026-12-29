from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower, trim

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("OrdersSilverTransformation") \
    .getOrCreate()

bronze_path = "/opt/airflow/data/bronze/olist_orders_dataset.csv"

df = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .csv(bronze_path)

print("Bronze record count:", df.count())

silver_df = df \
    .dropDuplicates(["order_id"]) \
    .withColumn("order_status", lower(trim(col("order_status")))) \
    .withColumn("order_purchase_timestamp", col("order_purchase_timestamp").cast("timestamp")) \
    .withColumn("order_approved_at", col("order_approved_at").cast("timestamp")) \
    .withColumn("order_delivered_carrier_date", col("order_delivered_carrier_date").cast("timestamp")) \
    .withColumn("order_delivered_customer_date", col("order_delivered_customer_date").cast("timestamp")) \
    .withColumn("order_estimated_delivery_date", col("order_estimated_delivery_date").cast("timestamp"))

output_path = "/opt/airflow/data/silver/orders"

silver_df.write \
    .mode("overwrite") \
    .parquet(output_path)

print("Silver record count:", silver_df.count())
print("Orders Silver transformation completed!")

spark.stop()