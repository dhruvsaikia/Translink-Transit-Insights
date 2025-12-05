import sys

assert sys.version_info >= (3, 5)  # make sure we have Python 3.5+

from pyspark.sql import SparkSession, functions as F, Window
from analysis_schemas import SHAPES_SCHEMA_ANALYSIS


# add more functions as necessary

def main(inputs, output):
    shapes_df = spark.read.parquet(inputs, schema=SHAPES_SCHEMA_ANALYSIS)
    w = Window.partitionBy("shape_id").orderBy("shape_pt_sequence")
    df_segments = (
        shapes_df
        .withColumn("next_lat", F.lead("shape_pt_lat").over(w))
        .withColumn("next_lon", F.lead("shape_pt_lon").over(w))
        .dropna(subset=["next_lat", "next_lon"])
        .select(
            "shape_id",
            F.col("shape_pt_lat").alias("lat1"),
            F.col("shape_pt_lon").alias("lon1"),
            F.col("next_lat").alias("lat2"),
            F.col("next_lon").alias("lon2"),
            "shape_pt_sequence"
        )
    )
    df_segments.write.mode("overwrite").parquet(output)


if __name__ == '__main__':
    inputs = sys.argv[1]
    output = sys.argv[2]
    spark = SparkSession.builder.appName('example code').getOrCreate()
    assert spark.version >= '3.0'  # make sure we have Spark 3.0+
    spark.sparkContext.setLogLevel('WARN')
    sc = spark.sparkContext
    main(inputs, output)
