from pyspark.sql import SparkSession
import sys
from pathlib import Path
from analysis_schemas import STOPS_SCHEMA_ANALYSIS, TRIPS_SCHEMA_ANALYSIS, STOP_TIMES_SCHEMA_ANALYSIS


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
    )

    stops_df = (
        spark.read
        .schema(STOPS_SCHEMA_ANALYSIS)
        .parquet(str(stops_path))
    )
    trips_df = (
        spark.read
        .schema(TRIPS_SCHEMA_ANALYSIS) 
        .parquet(str(trips_path))
    )



    stops_df.show()
    trips_df.show()
    stop_times_df.show()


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