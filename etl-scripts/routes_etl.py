from pyspark.sql import SparkSession, functions as F
import sys
from schemas import ROUTES_SCHEMA


def null_if_empty(col):
    # remove extra spaces & null check 
    return F.when(F.length(F.trim(col)) == 0, F.lit(None)).otherwise(F.trim(col))


def main(directory: str, release_date: str):
    # ToDo - replace with S3 Bucket
    filename = 'routes'
    path_in = f'{directory}/raw/static/{release_date}/{filename}.txt'
    path_out = f'{directory}/trusted/static/{filename}/{release_date}/'

    spark = (SparkSession.builder
             .appName("routes_ETL")
             .getOrCreate())
    spark.sparkContext.setLogLevel('ERROR')

    # extract the data - we have headers via txt / csv
    routes_raw = (spark.read
                  .option("header", True)
                  .option("mode", "PERMISSIVE")
                  .schema(ROUTES_SCHEMA)
                  .csv(path_in)
                  .drop("route_desc", "route_url", "route_color", "route_text_color"))

    # transform the data
    routes_clean = (routes_raw
                    .withColumn("route_id", null_if_empty(F.col("route_id")))
                    .withColumn("agency_id", null_if_empty(F.col("agency_id")))
                    .withColumn("route_short_name", null_if_empty(F.col("route_short_name")))
                    .withColumn("route_long_name", null_if_empty(F.col("route_long_name")))
                    .where(
        F.col("route_type").isNull() | F.col("route_type").isin(0, 1, 2, 3, 4, 5, 6, 7, 11, 12)
    )
                    # different types of route vehicles
                    .withColumn("route_display", F.coalesce(F.col("route_short_name"), F.col("route_long_name")))
                    .withColumn("route_family",
                                F.when(F.col("route_type") == 3, "bus")
                                .when(F.col("route_type") == 1, "metro")
                                .when(F.col("route_type") == 2, "rail")
                                .when(F.col("route_type") == 4, "ferry")
                                .when(F.col("route_type") == 0, "tram")
                                .when(F.col("route_type") == 11, "electric bus")
                                .when(F.col("route_type") == 12, "monorail")
                                .otherwise("other")
                                )
                    # rapidbus (R) check
                    .withColumn("is_rapidbus",
                                F.when(F.col("route_short_name").rlike(r"^[Rr]\s*\d+$"), F.lit(1)).otherwise(F.lit(0))
                                )
                    )

    # split the long names into origin / destination (for 2 parts) and origin/via/destination (for 3 parts)
    # NOTE: needs review after doing some research - may change
    parts = F.split(F.coalesce(F.col("route_long_name"), F.lit("")), "/")
    routes_clean = (
        routes_clean
        .withColumn("long_origin", F.when(F.size(parts) >= 1, F.trim(parts.getItem(0))))
        .withColumn("long_via", F.when(F.size(parts) >= 3, F.trim(parts.getItem(1))))
        .withColumn("long_dest", F.when(F.size(parts) >= 2, F.trim(F.element_at(parts, -1))))
    )

    # consistency check - check if there are more than one short/long name per route_id
    name_aggs = (
        routes_clean.groupBy("route_id")
        .agg(
            F.countDistinct("route_short_name").alias("n_short"),
            F.countDistinct("route_long_name").alias("n_long")
        )
    )
    routes_enriched = (
        routes_clean.join(name_aggs, "route_id", "left")
        .withColumn("name_inconsistent", (F.col("n_short") > 1) | (F.col("n_long") > 1))
        .drop("n_short", "n_long")
    )

    # drop a few columns, keep the rest - safety check for duplicates
    routes_final = (routes_enriched
                    .filter(F.col("route_id").isNotNull())
                    .select(
        "route_id", "agency_id",
        "route_short_name", "route_long_name",
        "route_type", "route_display",
        "route_family", "is_rapidbus",
        "long_origin", "long_via",
        "long_dest", "name_inconsistent"
    )
                    .dropDuplicates(["route_id"])
                    )

    # load the data - write into parquet - overwrite the output folder
    (routes_final.write
     .mode("overwrite")
     .option("compression", "snappy")
     .parquet(path_out))

    spark.stop()


if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Usage: spark-submit routes_etl.py release-date folder-directory")
        sys.exit(1)

    release = sys.argv[1]
    folder = sys.argv[2]
    main(folder, release)
