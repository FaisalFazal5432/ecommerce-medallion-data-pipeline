
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower, trim

INPUT_FILE = "/opt/airflow/data/bronze/olist_sellers_dataset.csv"
OUTPUT_DIR = "/opt/airflow/data/silver/sellers"


def main():
    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("SellersSilverTransformation")
        .getOrCreate()
    )

    print("Reading sellers dataset...")

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(INPUT_FILE)
    )

    print("Original rows:", df.count())

    df = df.dropDuplicates(["seller_id"])

    df = df.withColumn(
        "seller_city",
        lower(trim(col("seller_city")))
    )

    df = df.withColumn(
        "seller_state",
        trim(col("seller_state"))
    )

    df = df.withColumn(
        "seller_zip_code_prefix",
        col("seller_zip_code_prefix").cast("integer")
    )

    print("Rows after deduplication:", df.count())

    print("Final schema:")
    df.printSchema()

    print("Sample records:")
    df.show(5, truncate=False)

    df.write.mode("overwrite").option(
        "compression", "snappy"
    ).parquet(OUTPUT_DIR)

    print("Sellers Silver transformation completed!")
    print("Output:", OUTPUT_DIR)

    spark.stop()


if __name__ == "__main__":
    main()
