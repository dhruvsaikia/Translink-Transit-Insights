import sys

assert sys.version_info >= (3, 5)  # make sure we have Python 3.5+

from pyspark.sql import SparkSession, functions as F, types
from schemas import STOP_TIMES_SCHEMA


def validate_df(df):
    # Check required columns exist
    required = {"trip_id", "arrival_time", "departure_time",
                "stop_id", "stop_sequence"}

    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"Missing required GTFS columns: {missing}")
    # Check for duplicate (trip_id, stop_sequence) pairs
    dupes = df.groupBy("trip_id", "stop_sequence").count().filter("count > 1")
    if dupes.count() > 0:
        raise ValueError("Duplicate (trip_id, stop_sequence) pairs detected")
    # Validate stop_sequence
    if df.filter(F.col("stop_sequence") < 0).count() > 0:
        raise ValueError("stop_sequence contains negative values")
    # Validate stop_id
    if df.filter(F.col("stop_id").isNull()).count() > 0:
        raise ValueError("Found null stop_id values")


def main(directory: str, release_date: str):
    # ToDo - replace with S3 Bucket
    filename = 'stop_times'
    path_in = f'{directory}/raw/static/{release_date}/{filename}.txt'
    path_out = f'{directory}/trusted/static/{filename}/{release_date}/'

    stop_times_df = spark.read.csv(path_in, header=True, schema=STOP_TIMES_SCHEMA)
    stop_times_df.cache()
    validate_df(stop_times_df)
    minimized_df = stop_times_df.drop('stop_headsign', 'pickup_type', 'drop_off_type')
    minimized_df.write.parquet(path_out, mode='overwrite')


if __name__ == '__main__':
    release = sys.argv[1]
    folder = sys.argv[2]
    spark = SparkSession.builder.appName('stops_etl').getOrCreate()
    assert spark.version >= '3.0'  # make sure we have Spark 3.0+
    spark.sparkContext.setLogLevel('WARN')
    sc = spark.sparkContext
    main(folder, release)
