import sys
assert sys.version_info >= (3, 5) # make sure we have Python 3.5+

from pyspark.sql import SparkSession, functions as F, types

# Skipping 'stop_desc' and 'stop_url' as they are always null
# Don't think we need 'location_type', 'wheelchair_boarding, 'parent_station', or 'zone_id' for now
# Think we still need 'stop_code', 8761 stops have differing ids and codes
stops_schema = types.StructType([
    types.StructField('stop_id',             types.IntegerType(), nullable=False),
    types.StructField('stop_code',           types.IntegerType(), nullable=True),
    types.StructField('stop_desc',           types.StringType(),  nullable=True),
    types.StructField('stop_name',           types.StringType(),  nullable=True),
    types.StructField('stop_lat',            types.DoubleType(),  nullable=True),
    types.StructField('stop_lon',            types.DoubleType(),  nullable=True),
    types.StructField('zone_id',             types.StringType(),  nullable=True),
    types.StructField('stop_url',            types.StringType(),  nullable=True),
    types.StructField('location_type',       types.StringType(),  nullable=True),
    types.StructField('parent_station',      types.StringType(),  nullable=True),
    types.StructField('stop_timezone',       types.StringType(),  nullable=True),
    types.StructField('wheelchair_boarding', types.StringType(),  nullable=True),
    types.StructField('level_id',            types.StringType(),  nullable=True),
    types.StructField('platform_code',       types.StringType(),  nullable=True)
])


def validate_df(df):
    # Check required columns
    required = {"stop_id", "stop_name", "stop_lat", "stop_lon"}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"Missing required GTFS columns: {missing}")
    # Check if there are duplicate stop_id values
    dupes = df.groupBy("stop_id").count().filter("count > 1")
    if dupes.count() > 0:
        raise ValueError("Duplicate stop_id values detected")
    # Check for null lat/lon values
    null_geo = df.filter(F.col("stop_lat").isNull() | F.col("stop_lon").isNull())
    if null_geo.count() > 0:
        raise ValueError("Found stops without valid lat/lon")




def main(inputs, output):
    stops_df = spark.read.csv(inputs, header=True, schema=stops_schema)
    stops_df.cache()
    validate_df(stops_df)
    minimal_df = stops_df.drop('stop_url',  'location_type','wheelchair_boarding','parent_station','zone_id','stop_timezone','level_id','platform_code')
    minimal_df.write.parquet(output, mode='overwrite')  

if __name__ == '__main__':
    inputs = sys.argv[1]
    output = sys.argv[2]
    spark = SparkSession.builder.appName('stops_etl').getOrCreate()
    assert spark.version >= '3.0' # make sure we have Spark 3.0+
    spark.sparkContext.setLogLevel('WARN')
    sc = spark.sparkContext
    main(inputs, output)