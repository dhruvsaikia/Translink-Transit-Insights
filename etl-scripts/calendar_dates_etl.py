import sys

assert sys.version_info >= (3, 5)  # make sure we have Python 3.5+

from pyspark.sql import SparkSession, types
from pyspark.sql import functions as f
from schemas import CALENDAR_DATES_SCHEMA


def main(path_in: str, path_out: str):

    # Read the CSV file
    df = spark.read.option("header", True) \
        .option("dateFormat", "yyyyMMdd") \
        .schema(CALENDAR_DATES_SCHEMA) \
        .csv(path_in)

    # exception_types : 1 = added, 2 = removed

    # make sure the service id is trimmed
    df = df.select(
        f.trim(f.col("service_id")).alias("service_id"),
        f.col("date"),
        f.col("exception_type"),
    )
    # cast to integer type
    df = df.withColumn(
        "exception_type",
        f.col("exception_type").cast(types.IntegerType()),
    )
    df = df.filter(
        f.col("service_id").isNotNull()
        & f.col("date").isNotNull()
        & f.col("exception_type").isin(1, 2)
    )

    # df.show()
    # df.printSchema()

    # Write to parquet
    df.write.mode("overwrite").parquet(path_out)


if __name__ == '__main__':
    if len(sys.argv) != 3:
        print("Usage: calendar_dates_etl.py <release_date> <base_directory>")
        sys.exit(1)

    release = sys.argv[1]
    folder = sys.argv[2]
    path_in = f"{folder}/raw/static/{release}/calendar_dates.txt"
    path_out = f"{folder}/trusted/static/calendar_dates/{release}/"
    spark = SparkSession.builder.appName('Calendar Dates ETL').getOrCreate()
    assert spark.version >= '3.0'  # make sure we have Spark 3.0+
    spark.sparkContext.setLogLevel('WARN')
    sc = spark.sparkContext
    main(path_in, path_out)
