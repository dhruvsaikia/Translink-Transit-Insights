from pyspark.sql import SparkSession, functions as F, types as T
import sys

def null_if_empty(col):
    return F.when(F.length(F.trim(col)) == 0, F.lit(None)).otherwise(F.trim(col))

def main(in_csv_path: str, out_parquet_dir: str):
    spark = (SparkSession.builder
             .appName("gtfs_trips_etl")
             .getOrCreate())

    # schema here
    schema = T.StructType([
        T.StructField("route_id", T.StringType(), True),
        T.StructField("service_id", T.StringType(), True),
        T.StructField("trip_id", T.StringType(), True),
        T.StructField("trip_headsign", T.StringType(), True),
        T.StructField("trip_short_name", T.StringType(), True), 
        T.StructField("direction_id", T.IntegerType(), True),
        T.StructField("block_id", T.StringType(), True),
        T.StructField("shape_id", T.StringType(), True),
        T.StructField("wheelchair_accessible", T.IntegerType(), True),
        T.StructField("bikes_allowed", T.IntegerType(), True),
    ])

    # extract the data, same as routes
    trips_raw = (spark.read
                 .option("header", True)
                 .option("mode", "PERMISSIVE")
                 .schema(schema)
                 .csv(in_csv_path))

    # transform the data
    trips_clean = (
        trips_raw
            .withColumn("route_id", null_if_empty(F.col("route_id")))
            .withColumn("service_id", null_if_empty(F.col("service_id")))
            .withColumn("trip_id", null_if_empty(F.col("trip_id")))
            .withColumn("trip_headsign", null_if_empty(F.col("trip_headsign")))
            .withColumn("block_id", null_if_empty(F.col("block_id")))
            .withColumn("shape_id", null_if_empty(F.col("shape_id")))
            .where( (F.col("direction_id").isin(0,1)) | F.col("direction_id").isNull() )
            .where( (F.col("wheelchair_accessible").isin(0,1,2)) | F.col("wheelchair_accessible").isNull() )
            .where( (F.col("bikes_allowed").isin(0,1,2)) | F.col("bikes_allowed").isNull() )
    )

    # drop trip_short_name - its empty for ~62000 records
    trips_final = trips_clean.select(
        "route_id",
        "service_id",
        "trip_id",
        "trip_headsign",
        "direction_id",
        "block_id",
        "shape_id",
        "wheelchair_accessible",
        "bikes_allowed"
    ).dropDuplicates(["trip_id"])

    # load into parquet
    (trips_final.write
        .mode("overwrite")
        .option("compression", "snappy")
        .parquet(out_parquet_dir))

    spark.stop()

if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Usage: spark-submit trips_etl.py <path/to/trips.txt> <out/parquet/dir>")
        sys.exit(1)
    main(sys.argv[1], sys.argv[2])