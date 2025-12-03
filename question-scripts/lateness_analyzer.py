import sys
assert sys.version_info >= (3, 5) # make sure we have Python 3.5+
import re

from pyspark.sql import SparkSession, functions as F, types

# add more functions as necessary
temp_path = 'C:\School Work\Fall 2025\CPSC 732\Project\TransLink-Analysis\translink-data\processed-data\date=2025-11-30'
white_space_regex = re.compile(r'\s+')

def main(inputs, output):
    df = spark.read.parquet(inputs)
    filtered_df = (
        df
        .filter(F.col('arrival_delay').isNotNull())
        .filter(F.col('departure_delay').isNotNull())
        .filter(F.col('departure_time').isNotNull())
        .filter(F.col('arrival_time').isNotNull())
    )
    lateness_df = filtered_df.groupBy('route_id').agg(F.avg('arrival_delay').alias('avg_arrival_delay'), F.avg('departure_delay').alias('avg_departure_delay'))
    lateness_df.write.mode('overwrite').parquet(output)

if __name__ == '__main__':
    inputs = sys.argv[1]
    output = sys.argv[2]
    spark = SparkSession.builder.appName('example code').getOrCreate()
    assert spark.version >= '3.0' # make sure we have Spark 3.0+
    spark.sparkContext.setLogLevel('WARN')
    sc = spark.sparkContext
    main(inputs, output)