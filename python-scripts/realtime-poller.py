import requests
from google.transit import gtfs_realtime_pb2
import pandas as pd
from config import TRANSLINK_API_KEY, BASE_URL

# -----------------------------
# Replace with your GTFS-RT URL
# TransLink example placeholders:
TRIP_UPDATES_URL = BASE_URL + TRANSLINK_API_KEY
# -----------------------------

def main():
    # Fetch GTFS-RT protobuf feed (Binary format)
    response = requests.get(TRIP_UPDATES_URL)
    feed_bytes = response.content

    # Decode the feed to Protobuf object (Creating a FeedTime Python object from binary data)
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(feed_bytes)
    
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
            update_ts = tu.timestamp if tu.timestamp else None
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
    df.to_parquet('my_data.parquet')

    

if __name__ == "__main__":
    main()
