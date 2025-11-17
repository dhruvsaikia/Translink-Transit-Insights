from pyspark.sql import SparkSession, functions as F, types as T
import sys

def null_if_empty(col):
    # remove extra spaces & null check 
    return F.when(F.length(F.trim(col)) == 0, F.lit(None)).otherwise(F.trim(col))

def main(in_csv_path: str, out_parquet_dir: str):
    spark = (SparkSession.builder
             .appName("routes_ETL")
             .getOrCreate())

    # base schema, columns and types
    # dropped route_desc, route_url, route_color, route_text_color. 
    # route_desc and route_url always empty, route_color and route_text_color are not needed
    schema = T.StructType([
        T.StructField("route_id", T.StringType(), True),
        T.StructField("agency_id", T.StringType(), True),
        T.StructField("route_short_name", T.StringType(), True),
        T.StructField("route_long_name", T.StringType(), True),
        T.StructField("route_type", T.IntegerType(), True),
    ])

    # extract the data - we have headers via txt / csv 
    routes_raw = (spark.read
                  .option("header", True)
                  .option("mode", "PERMISSIVE")
                  .schema(schema)
                  .csv(in_csv_path))

    # transform the data
    routes_clean = (routes_raw
        .withColumn("route_id", null_if_empty(F.col("route_id")))
        .withColumn("agency_id", null_if_empty(F.col("agency_id")))
        .withColumn("route_short_name", null_if_empty(F.col("route_short_name")))
        .withColumn("route_long_name",  null_if_empty(F.col("route_long_name")))
        .where(
            F.col("route_type").isNull() | F.col("route_type").isin(0,1,2,3,4,5,6,7,11,12)
        )
        # different types of route vehicles
        .withColumn("route_display",F.coalesce(F.col("route_short_name"), F.col("route_long_name")))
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
            .withColumn("long_via",    F.when(F.size(parts) >= 3, F.trim(parts.getItem(1))))
            .withColumn("long_dest",   F.when(F.size(parts) >= 2, F.trim(F.element_at(parts, -1))))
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
        .parquet(out_parquet_dir))

    spark.stop()

if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Usage: spark-submit routes_etl.py <path/to/routes.txt> <out/parquet/dir>")
        sys.exit(1)
    main(sys.argv[1], sys.argv[2])