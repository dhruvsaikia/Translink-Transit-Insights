from pyspark.sql import types

TRANSFERS_SCHEMA = types.StructType([
    # These fields are required and always present
    types.StructField('from_stop_id', types.StringType(), nullable=False),
    types.StructField('to_stop_id', types.StringType(), nullable=False),
    types.StructField('transfer_type', types.IntegerType(), nullable=False),

    # This field is technically optional, so nullable=True is safest
    types.StructField('min_transfer_time', types.IntegerType(), nullable=True),

    # These fields are clearly empty (null) in many rows
    types.StructField('from_trip_id', types.StringType(), nullable=True),
    types.StructField('to_trip_id', types.StringType(), nullable=True)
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

# Skipping 'stop_desc' and 'stop_url' as they are always null
# Don't think we need 'location_type', 'wheelchair_boarding, 'parent_station', or 'zone_id' for now
# Think we still need 'stop_code', 8761 stops have differing ids and codes
STOPS_SCHEMA = types.StructType([
    types.StructField('stop_id',             types.IntegerType(), nullable=False),
    types.StructField('stop_code',           types.IntegerType(), nullable=True),
    types.StructField('stop_desc',           types.StringType(),  nullable=True),
    types.StructField('stop_name',           types.StringType(),  nullable=True),
    types.StructField('stop_lat',            types.DoubleType(),  nullable=True),
    types.StructField('stop_lon',            types.DoubleType(),  nullable=True),
    types.StructField('zone_id',             types.StringType(),  nullable=True),
    types.StructField('stop_url',            types.StringType(),  nullable=True),
    types.StructField('location_type',       types.StringType(),  nullable=True),
    types.StructField('parent_station',      types.StringType(),  nullable=True),
    types.StructField('stop_timezone',       types.StringType(),  nullable=True),
    types.StructField('wheelchair_boarding', types.StringType(),  nullable=True),
    types.StructField('level_id',            types.StringType(),  nullable=True),
    types.StructField('platform_code',       types.StringType(),  nullable=True)
])

# 'stop_headsign' is always null going to remove it.
# I don't think 'pickup_type' or 'drop_off_type' are useful, 
# they state whether buses are supposed to allow people on/off at specific stops.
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