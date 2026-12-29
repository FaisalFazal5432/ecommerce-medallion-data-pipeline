
import csv
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.functions import col, to_timestamp


# File locations
INPUT_FILE = "/opt/airflow/data/bronze/olist_order_reviews_dataset.csv"
OUTPUT_DIR = "/opt/airflow/data/silver/reviews"

# Expected CSV columns
COLUMNS = [
    "review_id",
    "order_id",
    "review_score",
    "review_comment_title",
    "review_comment_message",
    "review_creation_date",
    "review_answer_timestamp"
]


def read_reviews_csv():

    records = []

    with open(INPUT_FILE, "r", encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)

        for row in reader:
            record = tuple(
                value.strip() if value and value.strip() else None
                for value in (row[column] for column in COLUMNS)
            )

            records.append(record)

    return records


def main():

    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("ReviewsSilverTransformation")
        .getOrCreate()
    )

    print("Reading reviews using Python CSV parser...")

    records = read_reviews_csv()

    schema = StructType([
        StructField(column, StringType(), True)
        for column in COLUMNS
    ])

    df = spark.createDataFrame(records, schema=schema)

    print("Original rows:", df.count())

    # Remove duplicate review and order combinations
    df = df.dropDuplicates(["review_id", "order_id"])

    # Convert review score to integer
    df = df.withColumn(
        "review_score",
        col("review_score").cast("integer")
    )

    # Convert date columns to timestamps
    df = (
        df.withColumn(
            "review_creation_date",
            to_timestamp(col("review_creation_date"))
        )
        .withColumn(
            "review_answer_timestamp",
            to_timestamp(col("review_answer_timestamp"))
        )
    )

    print("Rows after deduplication:", df.count())

    print("Final schema:")
    df.printSchema()

    print("Sample records:")
    df.show(5, truncate=False)

    # Save as Snappy-compressed Parquet
    df.write \
        .mode("overwrite") \
        .option("compression", "snappy") \
        .parquet(OUTPUT_DIR)

    print("Reviews Silver transformation completed!")
    print("Output:", OUTPUT_DIR)

    spark.stop()


if __name__ == "__main__":
    main()
