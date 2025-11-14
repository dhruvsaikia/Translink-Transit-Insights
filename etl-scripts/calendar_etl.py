import sys
assert sys.version_info >= (3, 5) # make sure we have Python 3.5+

from pyspark.sql import SparkSession, functions, types

# add more functions as necessary

schema = types.StructType([
    types.StructField("service_id", types.StringType()),
    types.StructField("monday", types.StringType()),
    types.StructField("tuesday", types.StringType()),
    types.StructField("wednesday", types.StringType()),
    types.StructField("thursday", types.StringType()),
    types.StructField("friday", types.StringType()),
    types.StructField("saturday", types.StringType()),
    types.StructField("sunday", types.StringType()),
    types.StructField("start_date", types.DateType()),
    types.StructField("end_date", types.DateType()),
])

def main(inputs, output):
    # main logic starts here
    print(f"Processing calendar data from {inputs} to {output}")
    
    # Read the CSV file
    df = spark.read.option("header", True) \
                    .option("dateFormat", "yyyyMMdd") \
                    .schema(schema) \
                    .csv(inputs)
    


    df.show()
    
    # Write to parquet
    # df.write.mode("overwrite").parquet(output)

if __name__ == '__main__':
    inputs = sys.argv[1]
    output = sys.argv[2]
    spark = SparkSession.builder.appName('example code').getOrCreate()
    assert spark.version >= '3.0' # make sure we have Spark 3.0+
    spark.sparkContext.setLogLevel('WARN')
    sc = spark.sparkContext
    main(inputs, output)