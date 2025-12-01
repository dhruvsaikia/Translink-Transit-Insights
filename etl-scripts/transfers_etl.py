import sys

assert sys.version_info >= (3, 5)  # make sure we have Python 3.5+
from pyspark.sql import SparkSession, DataFrame
from schemas import TRANSFERS_SCHEMA


def clean_data(data: DataFrame) -> DataFrame:
    cleaned_data = data
    return cleaned_data


# find the most-viewed page each hour
def run(directory: str, release_date: str):
    # ToDo - replace with S3 Bucket
    filename = 'transfers'
    path_in = f'{directory}/raw/static/{release_date}/{filename}.txt'
    path_out = f'{directory}/trusted/static/{filename}/{release_date}/'

    # read file, include its name as column
    transfers_df = spark.read.csv(path_in, header="true", schema=TRANSFERS_SCHEMA)
    transfers_df = clean_data(transfers_df)
    transfers_df.write.parquet(path_out, mode='overwrite')


if __name__ == '__main__':
    release = sys.argv[1]
    folder = sys.argv[2]
    spark = SparkSession.builder.appName('Clean transfers by KG').getOrCreate()
    assert spark.version >= '3.0'  # make sure we have Spark 3.0+
    spark.sparkContext.setLogLevel('WARN')
    run(folder, release)
    # always at the end - simple print to make sure code runs in Python or PyPy
