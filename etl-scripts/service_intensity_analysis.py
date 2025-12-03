from pyspark.sql import SparkSession, functions as F
import sys

def main(routes_path, trips_path, out_dir):
    spark = SparkSession.builder.appName("Analysis_Service_Intensity").getOrCreate()

    # read parquet files 
    routes_df = spark.read.parquet(routes_path)
    trips_df = spark.read.parquet(trips_path)

    # agg the data, see how many route_ids 
    trip_counts = (
        trips_df
        .groupBy("route_id")
        .agg(F.count("trip_id").alias("total_trips"))
    )

    # join tables, get route information
    joined_df = (
        trip_counts
        .join(routes_df, on="route_id", how="left")
    )

    # clean and sort by busiest routes
    final_df = (
        joined_df
        .select(
            "route_display",      
            "total_trips",        
            "route_family",       
            "is_rapidbus"        
        )
        .orderBy(F.col("total_trips").desc())
    )

    # testing purposes
    print("--- TOP 10 BUSIEST ROUTES ---")
    final_df.show(10, truncate=False)

    # save results for Power BI
    final_df.write.mode("overwrite").parquet(out_dir)

    spark.stop()

    # hardcoded paths for now
if __name__ == "__main__":
    ROUTES = "translink-data/output/routes.parquet"
    TRIPS = "translink-data/output/trips.parquet"
    OUTPUT = "translink-data/output/service_intensity.parquet"
    
    main(ROUTES, TRIPS, OUTPUT)