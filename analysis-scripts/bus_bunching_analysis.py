from pyspark.sql import SparkSession, functions as F, Window
import sys
from pathlib import Path


def main(static_root, realtime_root, out_dir):
    """Detect and quantify bus bunching using GTFS static + realtime data.

    Parameters
    ----------
    static_root : str
        Root folder containing GTFS static data (e.g. translink-data/static).
    realtime_root : str
        Root folder containing GTFS realtime data (e.g. translink-data/realtime).
    out_dir : str
        Output folder for aggregated bus bunching metrics.
    """

    spark = SparkSession.builder.appName("Analysis_Bus_Bunching").getOrCreate()

    static_root = Path(static_root)
    realtime_root = Path(realtime_root)

    # ------------------------------------------------------------------
    # Step 1: For each route + direction, order vehicles by timestamp and
    # a distance proxy along the route (here we use stop_sequence).
    # ------------------------------------------------------------------

    # Read all GTFS-RT parquet snapshots under the realtime root.
    # This assumes a layout like realtime_root/2025-11-30/gtfs_rt_*.parquet.
    realtime_pattern = str(realtime_root / "*" / "gtfs_rt_*.parquet")
    rt_df = spark.read.parquet(realtime_pattern)

    # Derive a proper timestamp from arrival_time (epoch seconds).
    rt_df = rt_df.withColumn(
        "event_time",
        F.from_unixtime(F.col("arrival_time")).cast("timestamp"),
    )

    # After reading rt_df and adding event_time: drop to avoid ambiguos route_id
    rt_df = rt_df.drop("route_id")

    # Read curated trips parquet from the trusted layer to get trip_id and direction_id.
    # Expected location: translink-data/trusted/trips (relative to project root).
    trusted_trips_path = static_root.parent / "trusted" / "trips" / "2025-11-28"
    trips_df = (
        spark.read
        .parquet(str(trusted_trips_path))
        .select("trip_id", "direction_id", "route_id")
    )

    #print schema and show first 5 rows
    rt_df.printSchema()
    rt_df.show(5)
    trips_df.printSchema()
    trips_df.show(5)

    # spark.stop()

    rt_enriched = (
        rt_df
        .join(trips_df, on="trip_id", how="left")
    )


    # Window for ordering within each route + direction.
    w = (
        Window
        .partitionBy("route_id", "direction_id")
        .orderBy("event_time", "stop_sequence")
    )

    ordered_df = (
        rt_enriched
        .withColumn("order_index", F.row_number().over(w))
        .select(
            "route_id",
            "direction_id",
            "trip_id",
            "vehicle_id",
            "event_time",
            "stop_id",
            "stop_sequence",
            "arrival_delay",
            "departure_delay",
            "order_index",
        )
    )

    # Step 2: compute headways between consecutive observations per
    # route, direction, and stop. First, de-duplicate identical
    # observations at the same stop/time.
    dedup_df = ordered_df.dropDuplicates([
        "route_id",
        "direction_id",
        "stop_id",
        "event_time",
        "trip_id",
        "vehicle_id",
    ])

    headway_window = (
        Window
        .partitionBy("route_id", "direction_id", "stop_id")
        .orderBy("event_time")
    )

    headways_df = (
        dedup_df
        .withColumn("prev_event_time", F.lag("event_time").over(headway_window))
        .withColumn(
            "headway_seconds",
            (F.col("event_time").cast("long") - F.col("prev_event_time").cast("long")),
        )
    )

    # For inspection, only show rows where we have a meaningful headway
    # and a non-null route_id, and compute an initial bus bunching flag
    # based on a 180-second threshold.
    headways_nonnull = (
        headways_df
        .filter(
            (F.col("headway_seconds").isNotNull()) &
            F.col("route_id").isNotNull()
        )
        .withColumn(
            "is_bunched",
            F.col("headway_seconds") < F.lit(180),  # 3 minutes
        )
    )



    agg_df = (
        headways_nonnull
        .groupBy("route_id", "direction_id", "stop_id")
        .agg(
            F.count("*").alias("n_obs"),
            F.sum(F.when(F.col("is_bunched"), 1).otherwise(0)).alias("n_bunched"),
            F.avg("headway_seconds").alias("avg_headway_sec"),
            F.expr("percentile_approx(headway_seconds, 0.5)").alias("median_headway_sec"),
        )
        .withColumn("bunching_rate", F.col("n_bunched") / F.col("n_obs"))
    )

    route_df = (
        agg_df
        .groupBy("route_id", "direction_id")
        .agg(
            F.sum("n_obs").alias("n_obs"),
            F.sum("n_bunched").alias("n_bunched"),
            # weighted avg headway across stops on the route/direction
            (F.sum(F.col("avg_headway_sec") * F.col("n_obs")) / F.sum("n_obs")).alias("avg_headway_sec"),
        )
        .withColumn("bunching_rate", F.col("n_bunched") / F.col("n_obs"))
    )

    route_df = route_df.filter(F.col("n_obs") >= 50)  # 50 observations threshold

    route_df.orderBy(F.desc("bunching_rate")).show(50, truncate=False)

    # headways_nonnull.printSchema()
    # headways_nonnull.show(20, truncate=False)
    # agg_df.printSchema()
    # agg_df.show(20, truncate=False)

    # agg_df.orderBy(F.desc("bunching_rate")).show(50, truncate=False)

    # headways_df.write.mode("overwrite").parquet(out_dir)

    # spark.stop()


if __name__ == "__main__":
    # Hardcoded defaults; can be overridden via CLI args if desired later.
    STATIC_ROOT = "../translink-data/raw/static"
    REALTIME_ROOT = "../translink-data/raw/realtime"
    OUTPUT = "../translink-data/refined/bus_bunching"

    # Allow simple CLI override: python bus_bunching_analysis.py [static_root] [realtime_root] [out_dir]
    if len(sys.argv) >= 3:
        STATIC_ROOT = sys.argv[1]
        REALTIME_ROOT = sys.argv[2]
    if len(sys.argv) >= 4:
        OUTPUT = sys.argv[3]

    main(STATIC_ROOT, REALTIME_ROOT, OUTPUT)
