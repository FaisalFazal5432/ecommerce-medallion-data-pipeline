
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower, trim

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("PaymentsSilverTransformation") \
    .getOrCreate()

bronze_path = "/opt/airflow/data/bronze/olist_order_payments_dataset.csv"

df = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .csv(bronze_path)

print("Bronze record count:", df.count())

silver_df = df \
    .dropDuplicates(["order_id", "payment_sequential"]) \
    .withColumn("payment_type", lower(trim(col("payment_type")))) \
    .withColumn("payment_sequential", col("payment_sequential").cast("integer")) \
    .withColumn("payment_installments", col("payment_installments").cast("integer")) \
    .withColumn("payment_value", col("payment_value").cast("double"))

output_path = "/opt/airflow/data/silver/payments"

silver_df.write \
    .mode("overwrite") \
    .parquet(output_path)

print("Silver record count:", silver_df.count())
print("Payments Silver transformation completed!")

spark.stop()
