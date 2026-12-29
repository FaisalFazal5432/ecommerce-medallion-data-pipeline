
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window

INPUT_DIR = "/opt/airflow/data/silver/sellers"
OUTPUT_DIR = "/opt/airflow/data/gold/dim_sellers"


def main():

    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("GoldDimSellers")
        .getOrCreate()
    )

    print("Reading Silver sellers...")

    df = spark.read.parquet(INPUT_DIR)

    print("Original rows:", df.count())

    # Ensure one record per seller
    df = df.dropDuplicates(["seller_id"])

    # Generate surrogate seller keys
    window = Window.orderBy("seller_id")

    df = df.withColumn(
        "seller_key",
        row_number().over(window)
    )

    # Select dimension columns
    dim_sellers = df.select(
        "seller_key",
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state"
    )

    print("Final rows:", dim_sellers.count())

    print("Dimension schema:")
    dim_sellers.printSchema()

    print("Sample records:")
    dim_sellers.show(10, truncate=False)

    dim_sellers.write.mode("overwrite").option(
        "compression", "snappy"
    ).parquet(OUTPUT_DIR)

    print("dim_sellers created successfully!")
    print("Output:", OUTPUT_DIR)

    spark.stop()


if __name__ == "__main__":
    main()
