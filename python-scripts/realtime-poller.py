# Api polling
import requests
from google.transit import gtfs_realtime_pb2
# Output processing
import pandas as pd
from datetime import datetime, timezone
import numpy as np
# For AWS Lambda deployment
import boto3, json, logging, os

# AWS logging
logger = logging.getLogger()
logger.setLevel(logging.INFO)
# AWS Config (bucket name is stored as env variable in Lambda configuration) 
S3_BUCKET = os.environ.get("S3_BUCKET")
# Lazy loading API key
api_key = None
s3 = boto3.client('s3')

# Converts Python Feed object to pandas DataFrame
def feed_to_dataframe(feed):
    # Where we are going to store all our records (prior to pandas conversion)
    rows = []
    
    # Accessing TripUpdate
    for entity in feed.entity:
        if entity.HasField('trip_update'):
            # This is a TripUpdate entity (the entity that contains StopTimeUpdates which is what we want)
            tu = entity.trip_update
            # All the fields available in a StopTimeUpdate
            trip_id = tu.trip.trip_id
            route_id = tu.trip.route_id
            start_time = tu.trip.start_time
            start_date = tu.trip.start_date
            vehicle_id = tu.vehicle.id if tu.HasField("vehicle") else None
            update_ts = tu.timestamp


            # Looping through all StopTimeUpdates for this TripUpdate
            for stu in tu.stop_time_update:
                row = {
                    "trip_id": trip_id,
                    "route_id": route_id,
                    "start_time": start_time,
                    "start_date": start_date,
                    "vehicle_id": vehicle_id,
                    "timestamp": update_ts,

                    "stop_id": stu.stop_id,
                    "stop_sequence": stu.stop_sequence,

                    "arrival_delay": stu.arrival.delay if stu.HasField("arrival") else None,
                    "arrival_time": stu.arrival.time if stu.HasField("arrival") else None,
                    "departure_delay": stu.departure.delay if stu.HasField("departure") else None,
                    "departure_time": stu.departure.time if stu.HasField("departure") else None,
                }
                rows.append(row)
    df = pd.DataFrame(rows)
    return df

# Loads API key from AWS Secrets Manager
def get_api_key():
    global api_key
    if api_key is not None:
        return api_key
    # If our api_key isn't initialized, fetch it from Secrets Manager
    try:
        # Establish connection to Secrets Manager
        secrets = boto3.client("secretsmanager")  
        raw = secrets.get_secret_value(SecretId="translink_api_key")
        key = json.loads(raw["SecretString"])["TRANSLINK_API_KEY"]
        api_key = key
        return api_key
    # If we fail to get the key, log and raise
    except Exception as e:
        logger.error(f"Error retrieving API key: {e}")
        raise   

# Retrieves GTFS-RT feed from TransLink API and decodes it to Protobuf object
def get_feed():
    global api_key
    # If we haven't loaded the API key yet, do it now
    if api_key is None:
        get_api_key()
    try:
        # Fetch GTFS-RT protobuf feed (Binary format)
        response = requests.get(f"https://gtfsapi.translink.ca/v3/gtfsrealtime?apikey={api_key}", timeout=5)
        response.raise_for_status()
        feed_bytes = response.content

        # Decode the feed to Protobuf object (Creating a FeedTime Python object from binary data)
        feed = gtfs_realtime_pb2.FeedMessage()
        feed.ParseFromString(feed_bytes)
        return feed
    # If we fail to get the feed, log and raise
    except Exception as e:
        logger.error(f"Error retrieving GTFS-RT feed: {e}")
        raise
    

def lambda_handler(event, context):
    try:
        # Extract date and time for S3 output
        # We are using UTC because AWS uses UTC and it avoids daylight saving issues
        now = datetime.now(timezone.utc)
        run_time = now.strftime("%Y-%m-%dT%H-%M-%S")
        run_date = now.strftime("%Y-%m-%d")
        
        # Retrieve API key
        get_api_key()
        logger.info(f"api_key value: {api_key} repr={repr(api_key)}")


        # Get the GTFS-RT feed
        feed = get_feed()
        logger.info(f"GTFS-RT Feed retrieved")
        # Convert feed to DataFrame extracting trip updates
        df = feed_to_dataframe(feed)
        logger.info(f"GTFS-RT feed converted to Dataframe")
        # Trying to fix pyarrow object None issues
        df = df.replace({None: np.nan})
        # Save parquet locally (on the Lambda /tmp folder)
        local_path = f"/tmp/gtfs_rt_{run_time}.parquet"
        # Fixing out of "memory" issue on Lambda
        df.to_parquet(local_path, engine="pyarrow")
        logger.info(f"GTFS-RT Dataframe saved to parquet in Lambda tmp")

        # Upload to S3
        s3_path = s3_path = f"trusted/realtime-data/date={run_date}/gtfs_rt_{run_time}.parquet"
        s3.upload_file(local_path, S3_BUCKET, s3_path)
        return {"status": "success"}
    except Exception as e:
        logger.error(f"Error in lambda_handler: {e}")
        return {"status": "error", "message": str(e)}

