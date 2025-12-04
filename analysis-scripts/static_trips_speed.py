import sys

assert sys.version_info >= (3, 5)  # make sure we have Python 3.5+
from pyspark.sql import SparkSession, DataFrame, functions as f, Window
from schemas import STOP_TIMES_SCHEMA, ROUTES_SCHEMA, TRIPS_SCHEMA, SHAPES_SCHEMA

# TODO - update for S3 compatibility
DIRECTORY = '/home/kag18/BDLab/TransLink-Analysis/translink-data'

SCHEMAS = {
    'stop_times': STOP_TIMES_SCHEMA,
    'routes': ROUTES_SCHEMA,
    'trips': TRIPS_SCHEMA,
    'shapes': SHAPES_SCHEMA
}


def read_data(filename: str, release_date: str) -> DataFrame:
    # returns only one week data
    path_in = f'{DIRECTORY}/trusted/static/{filename}/{release_date}/'
    schema = SCHEMAS[filename]
    routes_df = spark.read.parquet(path_in, schema=schema)
    return routes_df


# def get_total_shape_distance(shapes_df: DataFrame) -> DataFrame:
#     # get last part with its distance
#     w = Window.partitionBy('shape_id').orderBy(f.col('shape_pt_sequence').desc())
#     max_shape_pt_sequence_df = (shapes_df.withColumn('rn', f.row_number().over(w))
#                                 .filter(f.col('rn') == 1)
#                                 .drop('rn'))
#     total_distance_shape_df = (max_shape_pt_sequence_df.select(['shape_id', 'shape_dist_traveled'])
#                                .withColumnRenamed('shape_dist_traveled', 'total_distance'))
#
#     return total_distance_shape_df


# I had issues with the datetime parser because some services ended after midnight
# GTFS standard uses 24+ hour standard i.e. 25h30 = 1h30 AM
def to_seconds(col_name):
    parts = f.split(f.trim(f.col(col_name)), ":")
    h = parts.getItem(0).cast("int")
    m = parts.getItem(1).cast("int")
    s = parts.getItem(2).cast("int")
    return (h * 3600) + (m * 60) + s


def combine_and_calculate_duration(start_df: DataFrame, end_df: DataFrame) -> DataFrame:
    combined_df = start_df.alias("s").join(
        end_df.alias("e"),
        on="trip_id",
        how="inner"
    )

    result_df = combined_df.select(
        f.col("trip_id"),
        f.col("s.stop_id").alias("start_stop_id"),
        f.col("e.stop_id").alias("end_stop_id"),
        f.col("s.departure_time").alias("start_time"),
        f.col("e.arrival_time").alias("end_time"),

        # Calculate duration using math: (EndSeconds - StartSeconds) / 60
        ((to_seconds("e.arrival_time") - to_seconds("s.departure_time")) / 60).alias("duration_minutes"),

        f.round(f.col("e.shape_dist_traveled"), 2).alias("total_distance_km")
    )

    return result_df


def write_data(data: DataFrame, folder_name):
    path_out = f'{DIRECTORY}/refined/static_trips_speed/{folder_name}/'
    data.write.parquet(path_out, mode='overwrite')


# find the most-viewed page each hour
def run(analysis_date: str):
    # a route can have many trips
    # each trip have a shape and distance
    # a route can have multiple trips (due to the shapes)
    # if the distance change week over week, it means trips or routes changed over the time.??
    # shapes is not reliable ? is it better to use the stop analysis.

    stop_times_df = read_data('stop_times', analysis_date).drop('timepoint').cache()
    # find last stop sequence for a given trip
    w = Window.partitionBy('trip_id').orderBy(f.col('stop_sequence').desc())
    last_stop_sequence_df = (stop_times_df.withColumn('rn', f.row_number().over(w))
                             .filter(f.col('rn') == 1)
                             .drop('rn', 'departure_time'))
    start_stop_sequence_df = stop_times_df.filter(f.col('stop_sequence') == 1).drop('arrival_time')

    final_stop_times_df = combine_and_calculate_duration(start_stop_sequence_df, last_stop_sequence_df)

    routes_df = (read_data('routes', '2025-11-28')
                 .select(['route_id', 'route_family', 'route_display', 'route_long_name'])
                 .withColumn('route_name', f.concat(f.col('route_display'), f.lit(' '), f.col('route_long_name')))
                 .drop('route_display', 'route_long_name'))

    trips_df = (read_data('trips', '2025-11-28')
                # block_id represents what bus or train or boat, not relevant
                .drop('block_id'))

    trips_routs_df = trips_df.join(routes_df, 'route_id', 'inner')

    # service_id = 1 -> weekdays
    # service_id = 2 -> saturday
    # service_id = 3 -> sunday
    # max distance of every shape is the latest of the sequence

    # TODO - write in the report why this approach is not the best. Instead, I am using stop times distance.
    # get shapes
    # shapes_df = read_data('shapes', '2025-11-28').cache()
    # total_distance_shape_df = get_total_shape_distance(shapes_df).cache()

    trips_time_dist_df = (trips_routs_df.join(final_stop_times_df, 'trip_id', 'left')
                          .withColumn('avg_speed_kmh',
                                      f.round(f.col('total_distance_km') / f.col('duration_minutes') * 60, 2))
                          .withColumn('analysis_batch_date', f.lit(analysis_date))
                          .orderBy(f.desc('total_distance_km'), f.asc('duration_minutes')))

    write_data(trips_time_dist_df, analysis_date)


if __name__ == '__main__':
    spark = SparkSession.builder.appName('Top longest route').getOrCreate()
    assert spark.version >= '3.0'  # make sure we have Spark 3.0+
    release_analysis_date = sys.argv[1]
    spark.sparkContext.setLogLevel('WARN')
    run(release_analysis_date)
