import duckdb
import os
import shutil

# duckdb input and output will be folders according to date
# NOTE: this process uses DuckDB to process the 23GB database, not Spark
DB_PATH = "translink-data/raw/historical_live/transit.db"
OUTPUT_DIR = "translink-data/trusted/live_history/historical_partitioned"

def main():
    if not os.path.exists(DB_PATH):
        return

    if os.path.exists(OUTPUT_DIR):
        try:
            if os.path.isdir(OUTPUT_DIR):
                shutil.rmtree(OUTPUT_DIR)
            else:
                os.remove(OUTPUT_DIR)
        except Exception as e:
            print(f"Warning during cleanup: {e}")
    
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    con = duckdb.connect(DB_PATH, read_only=True)

    print("Splitting files")

    query = f"""
        COPY (
            SELECT 
                route_id,
                vehicle_id,
                
                CAST(trip_id AS INTEGER) AS trip_id,
                CAST(direction_id AS INTEGER) AS direction_id,
                CAST(next_stop_id AS INTEGER) AS stop_id,
                
                start_date,         
                start_date AS date, 
                
                epoch(next_stop_arrival_delay) AS arrival_delay,
                
                next_stop_arrival_time AS arrival_time
                
            FROM rt_trip
            WHERE start_date >= '2025-01-06' 
              AND start_date <= '2025-04-20'
              AND next_stop_arrival_delay IS NOT NULL
              
        ) TO '{OUTPUT_DIR}' (FORMAT PARQUET, COMPRESSION SNAPPY, PARTITION_BY (date)); 
    """
    
    try:
        con.execute(query)
        print(f"Success! Data is partitioned in {OUTPUT_DIR}")
        print("Check your folder: You should now see folders like 'date=2025-01-06'.")
        
    except Exception as e:
        print(f"Failed: {e}")
    
    con.close()

if __name__ == "__main__":
    main()