
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower, trim

# Create Spark session
spark = SparkSession.builder \
    .master("local[*]") \
    .appName("CustomersSilverTransformation") \
    .getOrCreate()

# Read Bronze CSV
bronze_path = "/opt/airflow/data/bronze/olist_customers_dataset.csv"

df = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .csv(bronze_path)

print("Bronze record count:", df.count())

# Clean customer data
silver_df = df \
    .dropDuplicates(["customer_id"]) \
    .withColumn("customer_city", lower(trim(col("customer_city")))) \
    .withColumn("customer_state", trim(col("customer_state"))) \
    .withColumn("customer_zip_code_prefix", col("customer_zip_code_prefix").cast("integer"))

# Write Silver output as Parquet
output_path = "/opt/airflow/data/silver/customers"

silver_df.write \
    .mode("overwrite") \
    .parquet(output_path)

print("Silver record count:", silver_df.count())
print("Customers Silver transformation completed!")

spark.stop()
