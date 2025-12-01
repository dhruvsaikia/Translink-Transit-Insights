import sys

assert sys.version_info >= (3, 5)  # make sure we have Python 3.5+

from pyspark.sql import SparkSession, types
from pyspark.sql import functions as f

schema = types.StructType([
    types.StructField("service_id", types.StringType()),
    types.StructField("monday", types.StringType()),
    types.StructField("tuesday", types.StringType()),
    types.StructField("wednesday", types.StringType()),
    types.StructField("thursday", types.StringType()),
    types.StructField("friday", types.StringType()),
    types.StructField("saturday", types.StringType()),
    types.StructField("sunday", types.StringType()),
    types.StructField("start_date", types.DateType()),
    types.StructField("end_date", types.DateType()),
])


def main(directory: str, release_date: str):
    # main logic starts here
    # ToDo - replace with S3 Bucket
    filename = 'calendar'
    path_in = f'{directory}/raw/static/{release_date}/{filename}.txt'
    path_out = f'{directory}/trusted/static/{filename}/{release_date}/'

    # Read the CSV file
    df = spark.read.option("header", True) \
        .option("dateFormat", "yyyyMMdd") \
        .schema(schema) \
        .csv(path_in)

    days = [
        "monday",
        "tuesday",
        "wednesday",
        "thursday",
        "friday",
        "saturday",
        "sunday",
    ]

    # normalize service_id to remove leading/trailing whitespace
    # convert day columns from string "0"/"1" to integer 0/1
    df = df.select(
        f.trim(f.col("service_id")).alias("service_id"),
        *[
            f.when(
                f.trim(f.col(d)) == f.lit("1"),
                f.lit(1),
            ).otherwise(f.lit(0)).alias(d)
            for d in days
        ],
        f.col("start_date"),
        f.col("end_date"),
    )

    # count the number of active days for each service
    # add extra column for active days count
    df = df.withColumn(
        "active_days_count",
        f.col("monday")
        + f.col("tuesday")
        + f.col("wednesday")
        + f.col("thursday")
        + f.col("friday")
        + f.col("saturday")
        + f.col("sunday"),
    )

    # drop services with no active days
    df = df.filter(f.col("active_days_count") > 0)

    # add date sanity checks: drop rows with NULL start/end dates and where start_date > end_date
    df = df.filter(
        (f.col("start_date").isNotNull()) &
        (f.col("end_date").isNotNull()) &
        (f.col("start_date") <= f.col("end_date"))
    )

    # make extra column for active days array, weekday and weekend flags
    df = df.withColumn(
        "active_days_array",
        f.array(
            f.when(f.col("monday") == 1, f.lit("monday")),
            f.when(f.col("tuesday") == 1, f.lit("tuesday")),
            f.when(f.col("wednesday") == 1, f.lit("wednesday")),
            f.when(f.col("thursday") == 1, f.lit("thursday")),
            f.when(f.col("friday") == 1, f.lit("friday")),
            f.when(f.col("saturday") == 1, f.lit("saturday")),
            f.when(f.col("sunday") == 1, f.lit("sunday")),
        )
    ).withColumn(
        "is_weekday",
        (
                f.col("monday")
                + f.col("tuesday")
                + f.col("wednesday")
                + f.col("thursday")
                + f.col("friday")
        )
        == f.lit(5),
    ).withColumn(
        "is_weekend",
        (f.col("saturday") + f.col("sunday")) >= f.lit(1),
    )

    df.show()

    # Write to parquet
    df.write.mode("overwrite").parquet(path_out)


if __name__ == '__main__':
    release = sys.argv[1]
    folder = sys.argv[2]
    spark = SparkSession.builder.appName('Calendar ETL').getOrCreate()
    assert spark.version >= '3.0'  # make sure we have Spark 3.0+
    spark.sparkContext.setLogLevel('WARN')
    sc = spark.sparkContext
    main(folder, release)
