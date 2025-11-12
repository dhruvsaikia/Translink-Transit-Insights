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
    schema = T.StructType([
        T.StructField("route_id", T.StringType(), True),
        T.StructField("agency_id", T.StringType(), True),
        T.StructField("route_short_name", T.StringType(), True),
        T.StructField("route_long_name", T.StringType(), True),
        T.StructField("route_desc", T.StringType(), True),   
        T.StructField("route_type", T.IntegerType(), True),
        T.StructField("route_url", T.StringType(), True),   
        T.StructField("route_color", T.StringType(), True),
        T.StructField("route_text_color", T.StringType(), True), 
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
        .withColumn("route_color", null_if_empty(F.col("route_color")))
        .where(
            F.col("route_type").isNull() | F.col("route_type").isin(0,1,2,3,4,5,6,7,11,12)
        )
        .withColumn("route_color", F.when(F.col("route_color").isNotNull(),
                                          F.lower(F.regexp_replace("route_color", r"^#", "")))
                                   .otherwise(F.col("route_color")))
    )

    # drop a few columns, keep the rest - safety check for duplicates
    routes_final = routes_clean.select(
        "route_id", "agency_id", "route_short_name", "route_long_name", "route_type", "route_color"
    ).dropDuplicates(["route_id"])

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