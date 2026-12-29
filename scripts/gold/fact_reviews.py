
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("GoldFactReviews") \
    .getOrCreate()

# Read Silver reviews
reviews = spark.read.parquet(
    "/opt/airflow/data/silver/reviews"
)

# Read Gold fact_orders
fact_orders = spark.read.parquet(
    "/opt/airflow/data/gold/fact_orders"
)

# Join reviews with orders to obtain customer and purchase date keys
fact_reviews = reviews.join(
    fact_orders.select(
        "order_id",
        "customer_key",
        "purchase_date_key"
    ),
    on="order_id",
    how="inner"
)

# Select fact table columns
fact_reviews = fact_reviews.select(
    "review_id",
    "order_id",
    "customer_key",
    "purchase_date_key",
    "review_score",
    "review_comment_title",
    "review_comment_message",
    "review_creation_date",
    "review_answer_timestamp"
)

# Save as Parquet
output_path = "/opt/airflow/data/gold/fact_reviews"

fact_reviews.write \
    .mode("overwrite") \
    .parquet(output_path)

print("Fact Reviews transformation completed!")
print("Source review rows:", reviews.count())
print("Final fact rows:", fact_reviews.count())

fact_reviews.printSchema()
fact_reviews.show(5, truncate=False)

spark.stop()
