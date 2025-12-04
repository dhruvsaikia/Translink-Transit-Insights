from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import sys
import os

from analysis_schemas import ROUTES_SCHEMA_ANALYSIS

LIVE_DATA_PATH = "translink-data/trusted/live_history/historical_partitioned"
ROUTES_PATH = "translink-data/trusted/static/routes/jan_apr_2025"
OUTPUT_PATH    = "translink-data/refined/analysis_bus_bunching_dss/bunching_summary.parquet"


def main():
    spark = SparkSession.builder \
        .appName("Bus_Bunching_Analysis") \
        .config("spark.driver.memory", "4g") \
        .config("spark.executor.memory", "4g") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    print(f"Reading Live Data from: {LIVE_DATA_PATH}")
    live_df = spark.read.parquet(LIVE_DATA_PATH)
    routes_df = spark.read.schema(ROUTES_SCHEMA_ANALYSIS).parquet(ROUTES_PATH)

    window_spec = Window.partitionBy(
        "start_date", "route_id", "direction_id", "stop_id"
    ).orderBy("arrival_time")

    df_calculated = live_df.withColumn(
        "prev_arrival_time", 
        F.lag("arrival_time", 1).over(window_spec)
    )

    df_calculated = df_calculated.withColumn(
        "headway_seconds", 
        F.unix_timestamp("arrival_time") - F.unix_timestamp("prev_arrival_time")
    )

    # if headway is less than 180, its a bunched event
    BUNCHING_THRESHOLD = 180
    
    df_flagged = df_calculated.withColumn(
        "is_bunched", 
        F.when(
            (F.col("headway_seconds") < BUNCHING_THRESHOLD) & 
            (F.col("headway_seconds").isNotNull()) &
            (F.col("headway_seconds") > 0), 
            1
        ).otherwise(0)
    )

    # only average times that are less than 1hr 
    summary_df = (
        df_flagged
        .groupBy("start_date", "route_id")
        .agg(
            F.count("*").alias("total_stops_recorded"),
            F.sum("is_bunched").alias("total_bunched_events"),
            
            F.round(
                F.avg(F.when(F.col("headway_seconds") < 3600, F.col("headway_seconds"))), 
                0
            ).alias("avg_headway_seconds")
        )
        .withColumn("bunching_pct", 
                    F.round((F.col("total_bunched_events") / F.col("total_stops_recorded")) * 100, 2))
    )

    final_df = summary_df.join(routes_df, "route_id", "inner")
    final_df = final_df.filter(F.col("total_stops_recorded") > 50)
    
    final_df.write.mode("overwrite").parquet(OUTPUT_PATH)
    
    print("Operation succesful")
    spark.stop()

if __name__ == "__main__":
    main()