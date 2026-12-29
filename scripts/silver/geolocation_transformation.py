
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower, trim

INPUT_FILE = "/opt/airflow/data/bronze/olist_geolocation_dataset.csv"
OUTPUT_DIR = "/opt/airflow/data/silver/geolocation"


def main():
    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("GeolocationSilverTransformation")
        .getOrCreate()
    )

    print("Reading geolocation dataset...")

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(INPUT_FILE)
    )

    print("Original rows:", df.count())

    # Remove only completely identical records.
    df = df.dropDuplicates()

    # Normalize city and state text.
    df = df.withColumn(
        "geolocation_city",
        lower(trim(col("geolocation_city")))
    )

    df = df.withColumn(
        "geolocation_state",
        trim(col("geolocation_state"))
    )

    # Ensure correct data types.
    df = df.withColumn(
        "geolocation_lat",
        col("geolocation_lat").cast("double")
    )

    df = df.withColumn(
        "geolocation_lng",
        col("geolocation_lng").cast("double")
    )

    df = df.withColumn(
        "geolocation_zip_code_prefix",
        col("geolocation_zip_code_prefix").cast("integer")
    )

    # Validate geographic coordinate ranges.
    df = df.filter(
        (col("geolocation_lat").between(-90, 90)) &
        (col("geolocation_lng").between(-180, 180))
    )

    print("Rows after cleaning:", df.count())

    print("Final schema:")
    df.printSchema()

    print("Sample records:")
    df.show(5, truncate=False)

    df.write.mode("overwrite").option(
        "compression", "snappy"
    ).parquet(OUTPUT_DIR)

    print("Geolocation Silver transformation completed!")
    print("Output:", OUTPUT_DIR)

    spark.stop()


if __name__ == "__main__":
    main()
