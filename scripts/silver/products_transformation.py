
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower, trim


INPUT_FILE = "/opt/airflow/data/bronze/olist_products_dataset.csv"
OUTPUT_DIR = "/opt/airflow/data/silver/products"


def main():

    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("ProductsSilverTransformation")
        .getOrCreate()
    )

    print("Reading products dataset...")

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(INPUT_FILE)
    )

    print("Original rows:", df.count())

    # Remove duplicate products
    df = df.dropDuplicates(["product_id"])

    # Standardize product category names
    df = df.withColumn(
        "product_category_name",
        lower(trim(col("product_category_name")))
    )

    # Remove negative or invalid measurements
    measurement_columns = [
        "product_name_lenght",
        "product_description_lenght",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm"
    ]

    for column in measurement_columns:
        df = df.withColumn(
            column,
            col(column).cast("integer")
        )

        df = df.withColumn(
            column,
            when(col(column) < 0, None).otherwise(col(column))
        )

    print("Rows after deduplication:", df.count())

    print("Final schema:")
    df.printSchema()

    print("Sample records:")
    df.show(5, truncate=False)

    df.write \
        .mode("overwrite") \
        .option("compression", "snappy") \
        .parquet(OUTPUT_DIR)

    print("Products Silver transformation completed!")
    print("Output:", OUTPUT_DIR)

    spark.stop()


if __name__ == "__main__":
    from pyspark.sql.functions import when
    main()
