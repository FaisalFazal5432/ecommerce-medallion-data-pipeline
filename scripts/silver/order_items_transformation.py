
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("OrderItemsSilverTransformation") \
    .getOrCreate()

bronze_path = "/opt/airflow/data/bronze/olist_order_items_dataset.csv"

df = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .csv(bronze_path)

print("Bronze record count:", df.count())

silver_df = df \
    .dropDuplicates(["order_id", "order_item_id"]) \
    .withColumn("order_item_id", col("order_item_id").cast("integer")) \
    .withColumn("price", col("price").cast("double")) \
    .withColumn("freight_value", col("freight_value").cast("double")) \
    .withColumn("shipping_limit_date", col("shipping_limit_date").cast("timestamp"))

output_path = "/opt/airflow/data/silver/order_items"

silver_df.write \
    .mode("overwrite") \
    .parquet(output_path)

print("Silver record count:", silver_df.count())
print("Order Items Silver transformation completed!")

spark.stop()
