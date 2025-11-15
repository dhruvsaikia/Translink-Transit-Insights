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
