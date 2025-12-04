from pyspark.sql import SparkSession, functions as F, types as T
import sys
from schemas import TRIPS_SCHEMA


def null_if_empty(col):
    return F.when(F.length(F.trim(col)) == 0, F.lit(None)).otherwise(F.trim(col))


def main(directory: str, release_date: str):
    # ToDo - replace with S3 Bucket
    filename = 'trips'
    path_in = f'{directory}/raw/static/{release_date}/{filename}.txt'
    path_out = f'{directory}/trusted/static/{filename}/{release_date}/'

    spark = (SparkSession.builder
             .appName("gtfs_trips_etl")
             .getOrCreate())

    # extract the data, same as routes
    trips_raw = (spark.read
                 .option("header", True)
                 .option("mode", "PERMISSIVE")
                 .schema(TRIPS_SCHEMA)
                 .csv(path_in)
                 .drop("trip_short_name", "wheelchair_accessible", "bikes_allowed"))

    # transform the data
    trips_clean = (
        trips_raw
        .withColumn("route_id", null_if_empty(F.col("route_id")))
        .withColumn("service_id", null_if_empty(F.col("service_id")))
        .withColumn("trip_id", null_if_empty(F.col("trip_id")))
        .withColumn("trip_headsign", null_if_empty(F.col("trip_headsign")))
        .withColumn("block_id", null_if_empty(F.col("block_id")))
        .withColumn("shape_id", null_if_empty(F.col("shape_id")))
        .where((F.col("direction_id").isin(0, 1)) | F.col("direction_id").isNull())
    )

    trips_final = (trips_clean
                   .filter(F.col("trip_id").isNotNull())
                   .select("route_id",
                           "service_id",
                           "trip_id",
                           "trip_headsign",
                           "direction_id",
                           "block_id",
                           "shape_id", )
                   .dropDuplicates(["trip_id"])
                   )

    # load into parquet
    (trips_final.write
     .mode("overwrite")
     .option("compression", "snappy")
     .parquet(path_out))

    spark.stop()


if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Usage: spark-submit trips_etl.py <release_date> <base_directory>")
        sys.exit(1)
        
    release = sys.argv[1]
    folder = sys.argv[2]
    in_path = f"{folder}/raw/static/{release}/trips.txt"
    out_dir = f"{folder}/trusted/static/trips/{release}/"
    main(in_path, out_dir)

