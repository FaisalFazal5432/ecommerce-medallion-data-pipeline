
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    lit,
    date_format,
    year,
    month,
    dayofmonth,
    dayofweek,
    quarter,
    dayofyear,
    weekofyear,
    when,
    sequence,
    explode,
    to_date
)

START_DATE = "2016-01-01"
END_DATE = "2020-12-31"

OUTPUT_DIR = "/opt/airflow/data/gold/dim_date"


def main():

    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("GoldDimDate")
        .getOrCreate()
    )

    print("Generating calendar dates...")

    dates = spark.sql(f"""
        SELECT explode(
            sequence(
                to_date('{START_DATE}'),
                to_date('{END_DATE}'),
                interval 1 day
            )
        ) AS full_date
    """)

    dim_date = dates.select(
        (
            year("full_date") * 10000
            + month("full_date") * 100
            + dayofmonth("full_date")
        ).cast("int").alias("date_key"),

        col("full_date"),

        year("full_date").alias("year"),

        quarter("full_date").alias("quarter"),

        month("full_date").alias("month"),

        date_format("full_date", "MMMM").alias("month_name"),

        dayofmonth("full_date").alias("day"),

        dayofyear("full_date").alias("day_of_year"),

        dayofweek("full_date").alias("day_of_week"),

        date_format("full_date", "EEEE").alias("day_name"),

        weekofyear("full_date").alias("week_of_year"),

        when(dayofweek("full_date").isin(1, 7), True)
        .otherwise(False).alias("is_weekend")
    )

    print("Total calendar rows:", dim_date.count())

    print("Schema:")
    dim_date.printSchema()

    print("Sample records:")
    dim_date.show(10, truncate=False)

    dim_date.write.mode("overwrite").option(
        "compression", "snappy"
    ).parquet(OUTPUT_DIR)

    print("dim_date created successfully!")
    print("Output:", OUTPUT_DIR)

    spark.stop()


if __name__ == "__main__":
    main()
