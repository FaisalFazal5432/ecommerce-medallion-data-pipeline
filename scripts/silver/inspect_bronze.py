
from pyspark.sql import SparkSession
from pathlib import Path

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("InspectBronzeDatasets") \
    .getOrCreate()

bronze_dir = Path("/opt/airflow/data/bronze")

for file_path in sorted(bronze_dir.glob("*.csv")):
    print("\n" + "=" * 60)
    print("DATASET:", file_path.name)
    print("=" * 60)

    df = spark.read \
        .option("header", True) \
        .option("inferSchema", True) \
        .csv(str(file_path))

    print("Rows:", df.count())
    print("Columns:", len(df.columns))
    df.printSchema()

spark.stop()
