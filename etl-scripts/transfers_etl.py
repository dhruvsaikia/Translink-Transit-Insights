import sys

assert sys.version_info >= (3, 5)  # make sure we have Python 3.5+
from pyspark.sql.classic.dataframe import DataFrame
from pyspark.sql import SparkSession
from schemas import TRANSFERS_SCHEMA


def clean_data(data: DataFrame) -> DataFrame:
    print('cleaning data...')
    # ToDO - drop cols 'from_trip_id' and 'to_trip_id' ??
    cleaned_data = data
    return cleaned_data


# find the most-viewed page each hour
def run(inputs):
    # read file, include its name as column
    transfers_df = spark.read.csv(inputs, header="true", schema=TRANSFERS_SCHEMA)
    transfers_df = clean_data(transfers_df)

    # overwrite or append  - depends on our implementation
    transfers_df.write.parquet(output, mode='overwrite')


if __name__ == '__main__':
    inputs = sys.argv[1]
    output = sys.argv[2]
    spark = SparkSession.builder.appName('Clean transfers by KG').getOrCreate()
    assert spark.version >= '3.0'  # make sure we have Spark 3.0+
    spark.sparkContext.setLogLevel('WARN')
    run(inputs)
    # always at the end - simple print to make sure code runs in Python or PyPy
