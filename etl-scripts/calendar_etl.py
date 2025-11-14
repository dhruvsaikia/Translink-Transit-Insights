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

    # print("Pre rows:", df.count())

    days = [
        "monday",
        "tuesday",
        "wednesday",
        "thursday",
        "friday",
        "saturday",
        "sunday",
    ]

    # normalize service_id to remove leading/trailing whitespace
    # convert day columns from string "0"/"1" to integer 0/1
    df = df.select(
        functions.trim(functions.col("service_id")).alias("service_id"),
        *[
            functions.when(
                functions.trim(functions.col(d)) == functions.lit("1"),
                functions.lit(1),
            ).otherwise(functions.lit(0)).alias(d)
            for d in days
        ],
        functions.col("start_date"),
        functions.col("end_date"),
    )
    
    # count the number of active days for each service
    # add extra column for active days count
    df = df.withColumn(
        "active_days_count",
        functions.col("monday")
        + functions.col("tuesday")
        + functions.col("wednesday")
        + functions.col("thursday")
        + functions.col("friday")
        + functions.col("saturday")
        + functions.col("sunday"),
    )

    # drop services with no active days
    df = df.filter(functions.col("active_days_count") > 0)

    # add date sanity checks: drop rows with NULL start/end dates and where start_date > end_date
    df = df.filter(
        (functions.col("start_date").isNotNull()) &
        (functions.col("end_date").isNotNull()) &
        (functions.col("start_date") <= functions.col("end_date"))
    )

    # make extra column for active days array, weekday and weekend flags
    df = df.withColumn(
        "active_days_array",
        functions.array(
            functions.when(functions.col("monday") == 1, functions.lit("monday")),
            functions.when(functions.col("tuesday") == 1, functions.lit("tuesday")),
            functions.when(functions.col("wednesday") == 1, functions.lit("wednesday")),
            functions.when(functions.col("thursday") == 1, functions.lit("thursday")),
            functions.when(functions.col("friday") == 1, functions.lit("friday")),
            functions.when(functions.col("saturday") == 1, functions.lit("saturday")),
            functions.when(functions.col("sunday") == 1, functions.lit("sunday")),
        )
    ).withColumn(
        "is_weekday",
        (
            functions.col("monday")
            + functions.col("tuesday")
            + functions.col("wednesday")
            + functions.col("thursday")
            + functions.col("friday")
        )
        == functions.lit(5),
    ).withColumn(
        "is_weekend",
        (functions.col("saturday") + functions.col("sunday")) >= functions.lit(1),
    )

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