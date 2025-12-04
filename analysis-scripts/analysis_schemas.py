from pyspark.sql import types

# dropped 4, added 7 columns
ROUTES_SCHEMA_ANALYSIS = types.StructType([
    types.StructField("route_id", types.StringType(), True),
    types.StructField("agency_id", types.StringType(), True),
    types.StructField("route_short_name", types.StringType(), True),
    types.StructField("route_long_name", types.StringType(), True),
    types.StructField("route_type", types.IntegerType(), True),
    # new columns
    types.StructField("route_display", types.StringType(), True),
    types.StructField("route_family", types.StringType(), True),
    types.StructField("is_rapidbus", types.IntegerType(), True),
    types.StructField("long_origin", types.StringType(), True),
    types.StructField("long_via", types.StringType(), True),
    types.StructField("long_dest", types.StringType(), True),
    types.StructField("name_inconsistent", types.BooleanType(), True)
])

# dropped 3, added 0 columns
TRIPS_SCHEMA_ANALYSIS = types.StructType([
    types.StructField("route_id", types.StringType(), True),
    types.StructField("service_id", types.StringType(), True),
    types.StructField("trip_id", types.StringType(), True),
    types.StructField("trip_headsign", types.StringType(), True),
    types.StructField("direction_id", types.IntegerType(), True),
    types.StructField("block_id", types.StringType(), True),
    types.StructField("shape_id", types.StringType(), True)
])

# 'stop_headsign' is always null going to remove it.
# I don't think 'pickup_type' or 'drop_off_type' are useful, 
# they state whether buses are supposed to allow people on/off at specific stops.
STOP_TIMES_SCHEMA_ANALYSIS = types.StructType([
    types.StructField('trip_id', types.IntegerType(), False),
    types.StructField('arrival_time', types.StringType(), True),
    types.StructField('departure_time', types.StringType(), True),
    types.StructField('stop_id', types.IntegerType(), False),
    types.StructField('stop_sequence', types.IntegerType(), False),
    types.StructField('shape_dist_traveled', types.DoubleType(), True),
    types.StructField('timepoint', types.IntegerType(), True)
])

# Skipping 'stop_desc' and 'stop_url' as they are always null
# Don't think we need 'location_type', 'wheelchair_boarding, 'parent_station', or 'zone_id' for now
# Think we still need 'stop_code', 8761 stops have differing ids and codes
STOPS_SCHEMA_ANALYSIS = types.StructType([
    types.StructField('stop_id', types.IntegerType(), False),
    types.StructField('stop_code', types.IntegerType(), True),
    types.StructField('stop_desc', types.StringType(), True),
    types.StructField('stop_name', types.StringType(), True),
    types.StructField('stop_lat', types.DoubleType(), True),
    types.StructField('stop_lon', types.DoubleType(), True)
])

CALENDAR_SCHEMA_ANALYSIS = types.StructType([
    types.StructField("service_id", types.StringType(), True),
    types.StructField("monday", types.IntegerType(), True),
    types.StructField("tuesday", types.IntegerType(), True),
    types.StructField("wednesday", types.IntegerType(), True),
    types.StructField("thursday", types.IntegerType(), True),
    types.StructField("friday", types.IntegerType(), True),
    types.StructField("saturday", types.IntegerType(), True),
    types.StructField("sunday", types.IntegerType(), True),
    types.StructField("start_date", types.DateType(), True),
    types.StructField("end_date", types.DateType(), True),

    # new columns
    types.StructField("active_days_count", types.IntegerType(), True),
    types.StructField("active_days_array", types.ArrayType(types.StringType()), True),
    types.StructField("is_weekday", types.BooleanType(), True),
    types.StructField("is_weekend", types.BooleanType(), True)
])

CALENDAR_DATES_SCHEMA_ANALYSIS = types.StructType([
    types.StructField("service_id", types.StringType(), True),
    types.StructField("date", types.DateType(), True),
    types.StructField("exception_type", types.IntegerType(), True)
])

TRANSFERS_SCHEMA_ANALYSIS = types.StructType([
    # These fields are required and always present
    types.StructField('from_stop_id', types.StringType(), False),
    types.StructField('to_stop_id', types.StringType(), False),
    types.StructField('transfer_type', types.IntegerType(), False),

    # This field is technically optional, so nullable=True is safest
    types.StructField('min_transfer_time', types.IntegerType(), True),

    # These fields are clearly empty (null) in many rows
    types.StructField('from_trip_id', types.StringType(), True),
    types.StructField('to_trip_id', types.StringType(), True)
])

SHAPES_SCHEMA_ANALYSIS = types.StructType([
    # Required: An ID that uniquely identifies a shape.
    types.StructField('shape_id', types.StringType(), False),

    # Required: Latitude of a point in the shape.
    types.StructField('shape_pt_lat', types.DoubleType(), False),

    # Required: Longitude of a point in the shape.
    types.StructField('shape_pt_lon', types.DoubleType(), False),

    # Required: Sequence order of the point in the shape.
    types.StructField('shape_pt_sequence', types.IntegerType(), False),

    # Optional: Distance traveled from the start of the shape to this point.
    types.StructField('shape_dist_traveled', types.DoubleType(), True)
])


# Schema for reading realtime update parquet files
REALTIME_UPDATES_SCHEMA_ANALYSIS = types.StructType([
    types.StructField("trip_id", types.StringType(), nullable=True),
    types.StructField("route_id", types.StringType(), nullable=True),

    types.StructField("start_time", types.StringType(), nullable=True),
    types.StructField("start_date", types.StringType(), nullable=True),

    types.StructField("vehicle_id", types.StringType(), nullable=True),
    types.StructField("timestamp", types.LongType(), nullable=True),

    types.StructField("stop_id", types.StringType(), nullable=True),
    types.StructField("stop_sequence", types.LongType(), nullable=True),

    types.StructField("arrival_delay", types.DoubleType(), nullable=True),
    types.StructField("arrival_time", types.DoubleType(), nullable=True),

    types.StructField("departure_delay", types.DoubleType(), nullable=True),
    types.StructField("departure_time", types.DoubleType(), nullable=True),

    types.StructField("date", types.DateType(), nullable=True),
    types.StructField('shape_dist_traveled', types.DoubleType(), True)

])
