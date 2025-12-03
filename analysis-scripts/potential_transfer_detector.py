from pyspark.sql import SparkSession
import sys
from pathlib import Path
from analysis_schemas import STOPS_SCHEMA_ANALYSIS, TRIPS_SCHEMA_ANALYSIS, STOP_TIMES_SCHEMA_ANALYSIS
from pyspark.sql import functions as F

SCRIPT_DIR = Path(__file__).resolve().parent          # .../TransLink-Analysis/analysis-scripts
PROJECT_ROOT = SCRIPT_DIR.parent                      # .../TransLink-Analysis

DEFAULT_TRUSTED_STATIC_ROOT = PROJECT_ROOT / "translink-data" / "trusted" / "static"
DEFAULT_OUTPUT_ROOT = PROJECT_ROOT / "translink-data" / "refined" / "potential_transfers"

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
        .select("stop_id", "stop_code", "stop_desc", "stop_lat", "stop_lon")
    )
    trips_df = (
        spark.read
        .schema(TRIPS_SCHEMA_ANALYSIS) 
        .parquet(str(trips_path))
        .select("trip_id", "route_id", "service_id")
    )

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
                F.col("a.stop_code").cast("string"), # using stop code as well as stop desc for human readable label
                F.col("a.stop_desc")
            ).alias("from_stop_name"),
            F.concat_ws(
                " - ",
                F.col("b.stop_code").cast("string"),
                F.col("b.stop_desc")
            ).alias("to_stop_name"),
            "distance_m"
        )
    )

    # PARSE SCHEDULED TIMES
    # We’ll work in seconds since midnight 
    # so we can subtract times easily (GTFS allows hour > 23 for after-midnight).

    nearby_stops = nearby_stops.cache()

    nearby_stops.show()

    # stop_times_df.show()
    # stops_df.show()
    # trips_df.show()


    # TODO: add logic for detecting potential transfers here

    # spark.stop()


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