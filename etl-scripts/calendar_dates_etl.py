import sys
assert sys.version_info >= (3, 5) # make sure we have Python 3.5+

from pyspark.sql import SparkSession, functions, types

# add more functions as necessary

schema = types.StructType([
    types.StructField("service_id", types.StringType()),
    types.StructField("date", types.DateType()),
    types.StructField("exception_type", types.StringType()),
])

def main(inputs, output):
    # main logic starts here
    print(f"Processing calendar data from {inputs} to {output}")
    
    # Read the CSV file
    df = spark.read.option("header", True) \
                    .option("dateFormat", "yyyyMMdd") \
                    .schema(schema) \
                    .csv(inputs)

    # exception_types : 1 = added, 2 = removed

    # print("Pre rows:", df.count())

    # make sure the service id is trimmed
    df = df.select(
        functions.trim(functions.col("service_id")).alias("service_id"),
        functions.col("date"),
        functions.col("exception_type"),
    )
    # cast to integer type
    df = df.withColumn(
        "exception_type",
        functions.col("exception_type").cast(types.IntegerType()),
    )
    df = df.filter(
        functions.col("service_id").isNotNull()
        & functions.col("date").isNotNull()
        & functions.col("exception_type").isin(1, 2)
    )

    
    df.show()
    df.printSchema()
    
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