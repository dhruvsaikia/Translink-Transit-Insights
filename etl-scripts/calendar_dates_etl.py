import sys

assert sys.version_info >= (3, 5)  # make sure we have Python 3.5+

from pyspark.sql import SparkSession, types
from pyspark.sql import functions as f

# add more functions as necessary

schema = types.StructType([
    types.StructField("service_id", types.StringType()),
    types.StructField("date", types.DateType()),
    types.StructField("exception_type", types.StringType()),
])


def main(directory: str, release_date: str):
    # main logic starts here

    # ToDo - replace with S3 Bucket logic
    filename = 'calendar_dates'
    path_in = f'{directory}/raw/static/{release_date}/{filename}.txt'
    path_out = f'{directory}/trusted/static/{filename}/{release_date}/'

    # Read the CSV file
    df = spark.read.option("header", True) \
        .option("dateFormat", "yyyyMMdd") \
        .schema(schema) \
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

    df.show()
    df.printSchema()

    # Write to parquet
    df.write.mode("overwrite").parquet(path_out)


if __name__ == '__main__':
    release = sys.argv[1]
    folder = sys.argv[2]
    spark = SparkSession.builder.appName('Calendar Dates ETL').getOrCreate()
    assert spark.version >= '3.0'  # make sure we have Spark 3.0+
    spark.sparkContext.setLogLevel('WARN')
    sc = spark.sparkContext
    main(folder, release)
