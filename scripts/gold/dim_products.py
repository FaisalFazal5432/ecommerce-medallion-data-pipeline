
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window

PRODUCTS_DIR = "/opt/airflow/data/silver/products"
CATEGORY_DIR = "/opt/airflow/data/silver/category_translation"
OUTPUT_DIR = "/opt/airflow/data/gold/dim_products"


def main():

    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("GoldDimProducts")
        .getOrCreate()
    )

    print("Reading Silver products...")
    products = spark.read.parquet(PRODUCTS_DIR)

    print("Reading category translations...")
    categories = spark.read.parquet(CATEGORY_DIR)

    print("Products before join:", products.count())

    # Join product categories with their English translations
    df = products.join(
        categories,
        on="product_category_name",
        how="left"
    )

    # Generate surrogate product keys
    window = Window.orderBy("product_id")

    df = df.withColumn(
        "product_key",
        row_number().over(window)
    )

    # Select final dimension columns
    dim_products = df.select(
        "product_key",
        "product_id",
        "product_category_name",
        "product_category_name_english",
        "product_name_lenght",
        "product_description_lenght",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm"
    )

    print("Final product rows:", dim_products.count())

    print("Dimension schema:")
    dim_products.printSchema()

    print("Sample records:")
    dim_products.show(10, truncate=False)

    print("Products with missing English categories:",
          dim_products.filter(
              col("product_category_name_english").isNull()
          ).count())

    dim_products.write.mode("overwrite").option(
        "compression", "snappy"
    ).parquet(OUTPUT_DIR)

    print("dim_products created successfully!")
    print("Output:", OUTPUT_DIR)

    spark.stop()


if __name__ == "__main__":
    main()
