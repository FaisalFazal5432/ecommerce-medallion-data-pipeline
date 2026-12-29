
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window

INPUT_DIR = "/opt/airflow/data/silver/customers"
OUTPUT_DIR = "/opt/airflow/data/gold/dim_customers"


def main():

    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("GoldDimCustomers")
        .getOrCreate()
    )

    print("Reading Silver customers...")

    df = spark.read.parquet(INPUT_DIR)

    print("Original rows:", df.count())

    # Keep one record per customer ID
    df = df.dropDuplicates(["customer_id"])

    # Generate a deterministic surrogate key
    window = Window.orderBy("customer_id")

    df = df.withColumn(
        "customer_key",
        row_number().over(window)
    )

    # Select and organize dimension columns
    dim_customers = df.select(
        "customer_key",
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state"
    )

    print("Final rows:", dim_customers.count())

    print("Dimension schema:")
    dim_customers.printSchema()

    print("Sample records:")
    dim_customers.show(10, truncate=False)

    # Save as Snappy Parquet
    dim_customers.write.mode("overwrite").option(
        "compression", "snappy"
    ).parquet(OUTPUT_DIR)

    print("dim_customers created successfully!")
    print("Output:", OUTPUT_DIR)

    spark.stop()


if __name__ == "__main__":
    main()
