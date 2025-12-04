from pyspark.sql import SparkSession
import sys
from pathlib import Path
from analysis_schemas import STOPS_SCHEMA_ANALYSIS, TRIPS_SCHEMA_ANALYSIS, STOP_TIMES_SCHEMA_ANALYSIS, ROUTES_SCHEMA_ANALYSIS
from pyspark.sql import functions as F

SCRIPT_DIR = Path(__file__).resolve().parent          # .../TransLink-Analysis/analysis-scripts
PROJECT_ROOT = SCRIPT_DIR.parent                      # .../TransLink-Analysis

DEFAULT_TRUSTED_STATIC_ROOT = PROJECT_ROOT / "translink-data" / "trusted" / "static"
DEFAULT_OUTPUT_ROOT = PROJECT_ROOT / "translink-data" / "refined" / "potential_transfers"

def time_to_sec(col):
    parts = F.split(col, ":")
    # hour can be > 23 in GTFS
    return (
        parts.getItem(0).cast("int") * 3600 +
        parts.getItem(1).cast("int") * 60 +
        parts.getItem(2).cast("int")
    )


def main(trusted_static_root, release_date, out_dir):
    spark = (
        SparkSession.builder
        .appName("Analysis_Potential_Transfers")
        .getOrCreate()
    )

    trusted_static_root = Path(trusted_static_root)
    out_dir = Path(out_dir)

    stops_path = trusted_static_root / "stops" / f"{release_date}"
    trips_path = trusted_static_root / "trips" / f"{release_date}"
    stop_times_path = trusted_static_root / "stop_times" / f"{release_date}"
    routes_path = trusted_static_root / "routes" / f"{release_date}"

    stop_times_df = (
        spark.read
        .schema(STOP_TIMES_SCHEMA_ANALYSIS)
        .parquet(str(stop_times_path))
        .select("trip_id", "stop_id", "arrival_time", "departure_time", "stop_sequence")
    )
    stops_df = (
        spark.read
        .schema(STOPS_SCHEMA_ANALYSIS)
        .parquet(str(stops_path))
        .select("stop_id", "stop_code", "stop_name", "stop_lat", "stop_lon")
    )
    trips_df = (
        spark.read
        .schema(TRIPS_SCHEMA_ANALYSIS) 
        .parquet(str(trips_path))
        .select("trip_id", "route_id", "service_id")
    )
    routes_df = (
        spark.read
        .schema(ROUTES_SCHEMA_ANALYSIS)
        .parquet(str(routes_path))
    )

    # stops_df.show()

    # COMPUTE NEARBY STOP PAIRS using haversine https://en.wikipedia.org/wiki/Haversine_formula

    R = 6371000.0      # Earth radius in meters
    MAX_DIST_M = 600.0 # consider transfers within 600 m

    stops_rad = (
        stops_df
        .withColumn("lat_rad", F.radians("stop_lat"))
        .withColumn("lon_rad", F.radians("stop_lon"))
    )

    a = stops_rad.alias("a")
    b = stops_rad.alias("b")

    # small bounding-box prefilter to avoid full N^2
    # We’ll use a cheap lat/lon bounding-box filter to 
    # cut down the number of stop pairs, instead of doing 
    # an expensive all-pairs (N²) distance computation.
    MAX_DEG_LAT = 0.01
    MAX_DEG_LON = 0.01

    nearby_stops = (
        a.join(
            b,
            (F.abs(F.col("a.stop_lat") - F.col("b.stop_lat")) <= MAX_DEG_LAT) &
            (F.abs(F.col("a.stop_lon") - F.col("b.stop_lon")) <= MAX_DEG_LON)
        )
        .withColumn("dlat", F.col("b.lat_rad") - F.col("a.lat_rad"))
        .withColumn("dlon", F.col("b.lon_rad") - F.col("a.lon_rad"))
        .withColumn(
            "a_hav",
            F.pow(F.sin(F.col("dlat") / 2.0), 2)
            + F.cos(F.col("a.lat_rad")) * F.cos(F.col("b.lat_rad")) * F.pow(F.sin(F.col("dlon") / 2.0), 2)
        )
        .withColumn("c", 2.0 * F.asin(F.sqrt(F.col("a_hav"))))
        .withColumn("distance_m", F.col("c") * F.lit(R))
        .filter(F.col("distance_m") <= MAX_DIST_M)
        .select(
            F.col("a.stop_id").alias("from_stop_id"),
            F.col("b.stop_id").alias("to_stop_id"),
            F.concat_ws(
                " - ",
                F.col("a.stop_code").cast("string"), 
                F.col("a.stop_name")
            ).alias("from_stop_name"),
            F.concat_ws(
                " - ",
                F.col("b.stop_code").cast("string"),
                F.col("b.stop_name")
            ).alias("to_stop_name"),
            F.col("a.stop_lat").alias("lat_from"),
            F.col("a.stop_lon").alias("lon_from"),
            F.col("b.stop_lat").alias("lat_to"),
            F.col("b.stop_lon").alias("lon_to"),
            "distance_m"
        )
    )

    # PARSE SCHEDULED TIMES
    # We’ll work in seconds since midnight 
    # so we can subtract times easily (GTFS allows hour > 23 for after-midnight).

    stop_times = (
        stop_times_df
        .filter(F.col("arrival_time").isNotNull() & F.col("departure_time").isNotNull())
        .withColumn("arr_sec", time_to_sec(F.col("arrival_time")))
        .withColumn("dep_sec", time_to_sec(F.col("departure_time")))
        .join(trips_df, "trip_id", "inner")
        .join(
            stops_df.select("stop_id", "stop_code", "stop_name"),
            "stop_id",
            "left"
        )
        .withColumn(
            "stop_label",
            F.concat_ws(
                " - ",
                F.col("stop_code").cast("string"),
                F.col("stop_name")
            )
        )
        .cache()
    )


    # stop_times.show()

    # BUILD SCHEDULED ARRIVAL AND DEPARTURE EVENTS
    # We treat each row in stop_times as both an arrival and a departure at that stop, with its own scheduled times.

    arrivals = (
        stop_times
        # optional: only stops where you can alight (drop_off_type != 1)
        # .filter((F.col("drop_off_type").isNull()) | (F.col("drop_off_type") != "1"))
        .select(
            "service_id",
            F.col("route_id").alias("from_route_id"),
            F.col("trip_id").alias("from_trip_id"),
            F.col("stop_id").alias("from_stop_id"),
            # F.col("stop_code").alias("from_stop_code"),
            # F.col("stop_name").alias("from_stop_name"),
            F.col("stop_label").alias("from_stop_label"), 
            "arr_sec"
        )
    )

    departures = (
        stop_times
        # optional: only stops where you can board (pickup_type != 1)
        # .filter((F.col("pickup_type").isNull()) | (F.col("pickup_type") != "1"))
        .select(
            "service_id",
            F.col("route_id").alias("to_route_id"),
            F.col("trip_id").alias("to_trip_id"),
            F.col("stop_id").alias("to_stop_id"),
            # F.col("stop_code").alias("to_stop_code"),
            # F.col("stop_desc").alias("to_stop_desc"),
            F.col("stop_label").alias("to_stop_label"), 
            "dep_sec"
        )
    )

    # Attach nearby stops to arrivals

    # For each scheduled arrival at from_stop_id, 
    # we want all nearby to_stop_id that are within MAX_DIST_M walking distance.

    arrivals_with_near = (
        arrivals
        .join(
            nearby_stops,
            on="from_stop_id",   # uses from_stop_id from arrivals + from_stop_id from nearby_stops
            how="inner"
        )
        # Columns now: service_id, from_route_id, from_trip_id, from_stop_id, from_stop_name,
        # from_stop_name (from nearby), to_stop_id, to_stop_name, arr_sec, distance_m
    )

    # Join to departures to form scheduled transfer connections
    # We now join candidate arrivals to departures at nearby to_stop_id, such that the departure time is after the arrival.
    # We’ll compute layover_sec = dep_sec − arr_sec (layover_sec >= 20).


    MIN_LAYOVER_SEC = 20          # drop < 20 seconds
    MAX_LAYOVER_SEC = 20 * 60     # drop ultra-long transfers (> 20 min)

    transfers_raw = (
        arrivals_with_near
        .join(
            departures,
            on=["service_id", "to_stop_id"],  # join by shared keys, Spark keeps a single column for each key
            how="inner"
        )
        .filter(F.col("dep_sec") >= F.col("arr_sec"))  # departure must be after arrival
        .withColumn("layover_sec", F.col("dep_sec") - F.col("arr_sec"))
        .filter(F.col("layover_sec") >= MIN_LAYOVER_SEC)
        .filter(F.col("layover_sec") <= MAX_LAYOVER_SEC)
        .filter(F.col("from_trip_id") != F.col("to_trip_id"))  # ignore "transfers" within same trip
        .select(
            "service_id",
            "from_route_id", "from_trip_id",
            "from_stop_id", "from_stop_name",
            "to_route_id", "to_trip_id",
            "to_stop_id", "to_stop_name",
            "distance_m",
            "layover_sec",
            "arr_sec",
            "dep_sec",
            "lat_from",
            "lon_from",
            "lat_to",
            "lon_to",
        )
    )

    transfers_raw = transfers_raw.cache()

    # Compute required walking speed & rank tightest transfers
    # To find “which lay-overs require passengers to run/walk to make it on time,” we compute required walking speed.
    # for reference ~1.3 m/s ≈ 4.7 km/h = normal walk
    # ≥2.0 m/s ≈ 7.2 km/h = jogging

    transfers_with_speed = (
        transfers_raw
        .withColumn("required_speed_mps", F.col("distance_m") / F.col("layover_sec"))
        .withColumn("required_speed_kmh", F.col("required_speed_mps") * 3.6)
    )

    # transfers_with_speed.show()

    # Top worst individual transfers

    # worst_transfers_events = (
    #     transfers_with_speed
    #     .orderBy(F.col("required_speed_mps").desc(), F.col("distance_m").desc())
    #     .limit(100)
    # )


    # Aggregate: “between which routes are layovers very tight?”

    route_pair_stats = (
        transfers_with_speed
        .filter(F.col("from_route_id") != F.col("to_route_id"))  # only cross-route transfers
        .groupBy(
            "from_route_id",
            "to_route_id",
            "from_stop_id",
            "to_stop_id",
            "from_stop_name",
            "to_stop_name",
            "lat_from",
            "lon_from",
            "lat_to",
            "lon_to",
        )
        .agg(
            F.count("*").alias("num_scheduled_transfers"),
            F.min("layover_sec").alias("min_layover_sec"),
            F.max("distance_m").alias("max_distance_m"),
            F.max("required_speed_mps").alias("max_required_speed_mps"),
            F.max("required_speed_kmh").alias("max_required_speed_kmh")
        )
        .filter(F.col("num_scheduled_transfers") >= 5)  # ignore very rare route pairs
        .orderBy(F.col("max_required_speed_mps").desc())
    )

    route_pair_stats = route_pair_stats.drop("num_scheduled_transfers")

    # Filter between max achievable human speed by foot The record is 44.72 km/h (27.78 mph) https://en.wikipedia.org/wiki/Footspeed
    MAX_HUMAN_SPEED_KMH = 44.72

    route_pair_stats = route_pair_stats.filter(F.col("max_required_speed_kmh") <= MAX_HUMAN_SPEED_KMH)

    # sort by max_required_speed_kmh
    route_pair_stats = route_pair_stats.orderBy(F.col("max_required_speed_kmh").desc())
    
    # route_pair_stats.show(50, truncate=False)

    avg_speed_by_origin = (
        route_pair_stats
        .groupBy("from_stop_id", "from_stop_name", "lat_from", "lon_from")
        .agg(
            F.max("max_required_speed_kmh").alias("max_required_speed_kmh"),
            F.avg("max_required_speed_kmh").alias("avg_required_speed_kmh"),
            F.countDistinct("to_stop_id").alias("num_candidate_dest_stops"),
        )
        .orderBy(F.col("avg_required_speed_kmh").desc())
    )

    avg_speed_by_origin.show(50, truncate=False)

    # route_pair_stats.write.mode("overwrite").parquet(str(out_dir))
    avg_speed_by_origin.coalesce(1).write.mode("overwrite").csv(str(out_dir), header=True) 


if __name__ == "__main__":
    # Hardcoded defaults; can be overridden via CLI args if desired later.
    TRUSTED_STATIC_ROOT = DEFAULT_TRUSTED_STATIC_ROOT
    RELEASE_DATE = "2025-11-21"
    OUTPUT = DEFAULT_OUTPUT_ROOT

    if len(sys.argv) >= 3:
        TRUSTED_STATIC_ROOT = Path(sys.argv[1])
        RELEASE_DATE = sys.argv[2]
    if len(sys.argv) >= 4:
        OUTPUT = Path(sys.argv[3])

    main(TRUSTED_STATIC_ROOT, RELEASE_DATE, OUTPUT)