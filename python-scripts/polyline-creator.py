import sys
assert sys.version_info >= (3, 5) # make sure we have Python 3.5+

from pyspark.sql import SparkSession, functions as F, types
from etl_scripts.schemas import SHAPES_SCHEMA

# add more functions as necessary

def main(inputs, output):
    shapes_df = spark.read.parquet(inputs, schema=SHAPES_SCHEMA)
    shapes_df.printSchema()

if __name__ == '__main__':
    inputs = sys.argv[1]
    output = sys.argv[2]
    spark = SparkSession.builder.appName('example code').getOrCreate()
    assert spark.version >= '3.0' # make sure we have Spark 3.0+
    spark.sparkContext.setLogLevel('WARN')
    sc = spark.sparkContext
    main(inputs, output)