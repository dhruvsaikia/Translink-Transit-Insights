from pyspark.sql import types

STOP_TIMES_SCHEMA = types.StructType([
    types.StructField('trip_id', types.IntegerType(), nullable=False),
    types.StructField('arrival_time', types.StringType(), nullable=True),
    types.StructField('departure_time', types.StringType(), nullable=True),
    types.StructField('stop_id', types.IntegerType(), nullable=False),
    types.StructField('stop_sequence', types.IntegerType(), nullable=False),
    types.StructField('stop_headsign', types.StringType(), nullable=True),
    types.StructField('pickup_type', types.IntegerType(), nullable=True),
    types.StructField('drop_off_type', types.IntegerType(), nullable=True),
    types.StructField('shape_dist_traveled', types.DoubleType(), nullable=True),
    types.StructField('timepoint', types.IntegerType(), nullable=True)
])

TRIPS_SCHEMA = types.StructType([
    types.StructField("route_id", types.StringType(), True),
    types.StructField("service_id", types.StringType(), True),
    types.StructField("trip_id", types.StringType(), True),
    types.StructField("trip_headsign", types.StringType(), True),
    types.StructField("trip_short_name", types.StringType(), True),
    types.StructField("direction_id", types.IntegerType(), True),
    types.StructField("block_id", types.StringType(), True),
    types.StructField("shape_id", types.StringType(), True),
    types.StructField("wheelchair_accessible", types.StringType(), True),
    types.StructField("bikes_allowed", types.StringType(), True)
])

SHAPES_SCHEMA = types.StructType([
    # Required: An ID that uniquely identifies a shape.
    types.StructField('shape_id', types.StringType(), nullable=False),
    # Required: Latitude of a point in the shape.
    types.StructField('shape_pt_lat', types.DoubleType(), nullable=False),
    # Required: Longitude of a point in the shape.
    types.StructField('shape_pt_lon', types.DoubleType(), nullable=False),
    # Required: Sequence order of the point in the shape.
    types.StructField('shape_pt_sequence', types.IntegerType(), nullable=False),
    # Optional: Distance traveled from the start of the shape to this point.
    types.StructField('shape_dist_traveled', types.DoubleType(), nullable=True)
])

ROUTES_SCHEMA = types.StructType([
    types.StructField("route_id", types.StringType(), False),
    types.StructField("agency_id", types.StringType(), False),
    types.StructField("route_short_name", types.StringType(), True),
    types.StructField("route_long_name", types.StringType(), True),
    types.StructField("route_type", types.IntegerType(), True),
    types.StructField("route_display", types.StringType(), True),
    types.StructField("route_family", types.StringType(), True),
    types.StructField("is_rapidbus", types.IntegerType(), True),
    types.StructField("long_origin", types.StringType(), True),
    types.StructField("long_via", types.StringType(), True),
    types.StructField("long_dest", types.StringType(), True),
    types.StructField("name_inconsistent", types.BooleanType(), True)
])
