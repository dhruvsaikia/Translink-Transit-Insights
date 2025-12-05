import sys

assert sys.version_info >= (3, 5)  # make sure we have Python 3.5+

from pathlib import Path
from pyspark.sql import SparkSession, functions as F, types
from analysis_schemas import REALTIME_UPDATES_SCHEMA_ANALYSIS

SCRIPT_DIR = Path(__file__).resolve().parent  # .../TransLink-Analysis/analysis-scripts
PROJECT_ROOT = SCRIPT_DIR.parent  # .../TransLink-Analysis

DEFAULT_INPUT_PATH = PROJECT_ROOT / "translink-data" / "trusted" / "live_history" / "historical_partitioned"
DEFAULT_OUTPUT_PATH = PROJECT_ROOT / "translink-data" / "refined" / "lateness"


def load_clean_data(input):
    df = spark.read.parquet(str(input), schema=REALTIME_UPDATES_SCHEMA_ANALYSIS)
    filtered_df = (
        df
        .filter(F.col('arrival_delay').isNotNull())
        .filter(F.col('departure_delay').isNotNull())
        .filter(F.col('departure_time').isNotNull())
        .filter(F.col('arrival_time').isNotNull())
    )
    return filtered_df


def main(input_path, output):
    df = load_clean_data(input_path)
    df.cache()
    # Average delay per route
    route_performance = (
        df.groupBy("route_id")
        .agg(
            F.avg((F.col("arrival_delay") > 0).cast("int")).alias("pct_late"),
            F.avg((F.col("arrival_delay") < 0).cast("int")).alias("pct_early"),
            F.avg((F.col("arrival_delay") == 0).cast("int")).alias("pct_on_time"),
            F.avg(F.col("arrival_delay")).alias("avg_delay")
        )
    )
    route_performance.write.mode('overwrite').parquet(str(output) + '/route_performance')

    # Average delay per stop
    stop_congestion = (
        df.groupBy("stop_id")
        .agg(
            F.avg("arrival_delay").alias("avg_delay"),
            F.avg((F.col("arrival_delay") > 0).cast("int")).alias("pct_late"),
            F.avg((F.col("arrival_delay") < 0).cast("int")).alias("pct_early"),
            F.avg((F.col("arrival_delay") == 0).cast("int")).alias("pct_on_time")
        )
    )
    stop_congestion.write.mode('overwrite').parquet(str(output) + '/stop_congestion')

    # Average delay per route by stop
    stop_summary = (
        df.groupBy("route_id", "stop_id")
        .agg(
            F.avg("arrival_delay").alias("avg_delay_sec"),
            F.avg((F.col("arrival_delay") > 0).cast("int")).alias("pct_late"),
            F.count("*").alias("num_samples")
        )
    )
    stop_summary.write.parquet(str(output) + '/route_stop_performance', mode='overwrite')

    # 30 second buckets for histogram
    df2 = df.withColumn(
        "delay_bucket_sec",
        (F.floor(F.col("arrival_delay") / 30) * 30)
    )

    hist = (
        df2.groupBy("route_id", "delay_bucket_sec")
        .count()
    )
    hist.write.parquet(str(output) + '/route_delay_histogram', mode='overwrite')


if __name__ == '__main__':
    # Hardcoded defaults; can be overridden via CLI args if desired later.
    input_path = Path(sys.argv[1]) if len(sys.argv) > 1 else DEFAULT_INPUT_PATH
    output = Path(sys.argv[2]) if len(sys.argv) > 2 else DEFAULT_OUTPUT_PATH
    
    spark = SparkSession.builder.appName('example code').getOrCreate()
    assert spark.version >= '3.0'  # make sure we have Spark 3.0+
    spark.sparkContext.setLogLevel('ERROR')
    sc = spark.sparkContext
    main(input_path, output)
