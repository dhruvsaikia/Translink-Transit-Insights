import sys
assert sys.version_info >= (3, 5) # make sure we have Python 3.5+

from pyspark.sql import SparkSession, functions as F, types

# Skipping 'stop_desc' and 'stop_url' as they are always null
# Don't think we need 'location_type', 'wheelchair_boarding, 'parent_station', or 'zone_id' for now
# Think we still need 'stop_code', 8761 stops have differing ids and codes
stops_schema = types.StructType([
    types.StructField('stop_id', types.IntegerType(), nullable=False),
    types.StructField('stop_code', types.IntegerType(), nullable=True),
    types.StructField('stop_desc', types.StringType(), nullable=True),
    types.StructField('stop_name', types.StringType(), nullable=True),
    types.StructField('stop_lat', types.DoubleType(), nullable=True),
    types.StructField('stop_lon', types.DoubleType(), nullable=True)
])

def main(inputs, output):
    stops_df = spark.read.csv(inputs, header=True, schema=stops_schema)
    minimal_df = stops_df.drop('stop_desc')
    minimal_df.write.parquet(output, mode='overwrite')  

if __name__ == '__main__':
    inputs = sys.argv[1]
    output = sys.argv[2]
    spark = SparkSession.builder.appName('stops_etl').getOrCreate()
    assert spark.version >= '3.0' # make sure we have Spark 3.0+
    spark.sparkContext.setLogLevel('WARN')
    sc = spark.sparkContext
    main(inputs, output)