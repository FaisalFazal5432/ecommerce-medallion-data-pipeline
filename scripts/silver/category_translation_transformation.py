
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower, trim

INPUT_FILE = "/opt/airflow/data/bronze/product_category_name_translation.csv"
OUTPUT_DIR = "/opt/airflow/data/silver/category_translation"


def main():
    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("CategoryTranslationSilverTransformation")
        .getOrCreate()
    )

    print("Reading category translation dataset...")

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(INPUT_FILE)
    )

    print("Original rows:", df.count())

    df = df.dropDuplicates(["product_category_name"])

    df = df.withColumn(
        "product_category_name",
        lower(trim(col("product_category_name")))
    )

    df = df.withColumn(
        "product_category_name_english",
        lower(trim(col("product_category_name_english")))
    )

    print("Rows after deduplication:", df.count())

    print("Final schema:")
    df.printSchema()

    print("Sample records:")
    df.show(10, truncate=False)

    df.write.mode("overwrite").option(
        "compression", "snappy"
    ).parquet(OUTPUT_DIR)

    print("Category Translation Silver transformation completed!")
    print("Output:", OUTPUT_DIR)

    spark.stop()


if __name__ == "__main__":
    main()
