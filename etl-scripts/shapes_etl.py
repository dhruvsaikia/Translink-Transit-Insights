import sys

assert sys.version_info >= (3, 5)  # make sure we have Python 3.5+
from pyspark.sql.classic.dataframe import DataFrame
from pyspark.sql import SparkSession
from schemas import SHAPES_SCHEMA


def clean_data(data: DataFrame) -> DataFrame:
    # no need to drop anything. It is the actual shape of a route.
    cleaned_data = data
    return cleaned_data


# find the most-viewed page each hour
def run(directory: str, release_date: str):
    """
    :param release_date: argument provided by orchestrator that must contain the date corresponding to this file
    :param directory: Directory or bucket where the data is/(will be) stored.
    :return: None
    """
    # ToDo - replace with S3 Bucket
    path_in = f'{directory}/raw/static/{release_date}/shapes.txt'
    path_out = f'{directory}/trusted/static/shapes/{release_date}/'

    print(path_in)
    print(path_out)

    # read file, include its name as column
    shapes_df = spark.read.csv(path_in, header="true", schema=SHAPES_SCHEMA)
    shapes_df = clean_data(shapes_df)
    shapes_df.write.parquet(path_out, mode='overwrite')


if __name__ == '__main__':
    release = sys.argv[1]
    folder = sys.argv[2]
    spark = SparkSession.builder.appName('Shapes.txt ETL').getOrCreate()
    assert spark.version >= '3.0'  # make sure we have Spark 3.0+
    spark.sparkContext.setLogLevel('WARN')
    run(folder, release)
