
from pyspark.sql import SparkSession
from pyspark.sql.functions import row_number
from pyspark.sql.window import Window

INPUT_DIR = "/opt/airflow/data/silver/geolocation"
OUTPUT_DIR = "/opt/airflow/data/gold/dim_geolocation"


def main():

    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("GoldDimGeolocation")
        .getOrCreate()
    )

    print("Reading Silver geolocation...")

    df = spark.read.parquet(INPUT_DIR)

    print("Original rows:", df.count())

    # Keep distinct geographic records.
    # Multiple coordinates for one ZIP prefix are valid.
    df = df.dropDuplicates([
        "geolocation_zip_code_prefix",
        "geolocation_lat",
        "geolocation_lng",
        "geolocation_city",
        "geolocation_state"
    ])

    print("Rows after deduplication:", df.count())

    # Generate surrogate keys
    window = Window.orderBy(
        "geolocation_zip_code_prefix",
        "geolocation_lat",
        "geolocation_lng"
    )

    df = df.withColumn(
        "geolocation_key",
        row_number().over(window)
    )

    dim_geolocation = df.select(
        "geolocation_key",
        "geolocation_zip_code_prefix",
        "geolocation_lat",
        "geolocation_lng",
        "geolocation_city",
        "geolocation_state"
    )

    print("Final rows:", dim_geolocation.count())

    print("Dimension schema:")
    dim_geolocation.printSchema()

    print("Sample records:")
    dim_geolocation.show(10, truncate=False)

    dim_geolocation.write.mode("overwrite").option(
        "compression", "snappy"
    ).parquet(OUTPUT_DIR)

    print("dim_geolocation created successfully!")
    print("Output:", OUTPUT_DIR)

    spark.stop()


if __name__ == "__main__":
    main()
