import sys
assert sys.version_info >= (3, 5) # make sure we have Python 3.5+

from pyspark.sql import SparkSession, functions as F, types

# 'stop_headsign' is always null going to remove it.
# I don't think 'pickup_type' or 'drop_off_type' are useful, 
# they state whether buses are supposed to allow people on/off at specific stops.

stop_times_schema = types.StructType([
    types.StructField('trip_id', types.IntegerType(), nullable=False),
    types.StructField('arrival_time', types.StringType(), nullable=True),
    types.StructField('departure_time', types.StringType(), nullable=True),
    types.StructField('stop_id', types.IntegerType(), nullable=False),
    types.StructField('stop_sequence', types.IntegerType(), nullable=False),
    types.StructField('stop_headsign', types.StringType(), nullable=True),
    types.StructField('pickup_type', types.IntegerType(), nullable=True),
    types.StructField('drop_off_type', types.IntegerType(), nullable=True),
    types.StructField('timepoint', types.IntegerType(), nullable=True)
])

def main(inputs, output):
    stop_times_df = spark.read.csv(inputs, header=True, schema=stop_times_schema)
    # stop_times_df.printSchema()
    # Figuring out the number of unique entries in each column
    # distinct_counts_exprs = [F.countDistinct(c).alias(c) for c in stop_times_df.columns]
    # stop_times_df.select(*distinct_counts_exprs).show()
    
    # Print all unique values for columns with low cardinality along with their counts
    # columns_to_check = ['pickup_type', 'drop_off_type', 'timepoint']
    # for col in columns_to_check:
    #     print(f"\n=== Value counts for '{col}' ===")
    #     stop_times_df.groupBy(col).count().orderBy(F.desc("count")).show(truncate=False)
    minimized_df = stop_times_df.drop('stop_headsign', 'pickup_type', 'drop_off_type')
    minimized_df.write.parquet(output, mode='overwrite')


if __name__ == '__main__':
    inputs = sys.argv[1]
    output = sys.argv[2]
    spark = SparkSession.builder.appName('stops_etl').getOrCreate()
    assert spark.version >= '3.0' # make sure we have Spark 3.0+
    spark.sparkContext.setLogLevel('WARN')
    sc = spark.sparkContext
    main(inputs, output)