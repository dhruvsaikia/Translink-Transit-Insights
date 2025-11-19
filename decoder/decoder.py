from google.transit import gtfs_realtime_pb2
import datetime
import json

def load_vehicle_positions(file_path: str):
    feed = gtfs_realtime_pb2.FeedMessage()
    with open(file_path, "rb") as f:
        feed.ParseFromString(f.read())

    rows = []
    for entity in feed.entity:
        if not entity.HasField("vehicle"):
            continue

        v = entity.vehicle
        row = {
            "entity_id": entity.id,
            "trip_id": v.trip.trip_id if v.trip.trip_id else None,
            "route_id": v.trip.route_id if v.trip.route_id else None,
            "vehicle_id": v.vehicle.id if v.vehicle.id else None,
            "lat": v.position.latitude if v.position.latitude else None,
            "lon": v.position.longitude if v.position.longitude else None,
            "bearing": v.position.bearing if v.position.bearing else None,
            "timestamp": (
                datetime.datetime.fromtimestamp(v.timestamp)
                if v.timestamp else None
            )
        }
        rows.append(row)

    return rows

if __name__ == "__main__":
    print("Decoder started")
    print("Loading vehicle positions...")
    rows = load_vehicle_positions("translink_gtfsposition.pb")
    print("row preview:")
    print(rows[:3])
    with open("rows_sample.json", "w") as f:
        json.dump(rows[:10], f, default=str, indent=2)
    print("Decoder finished")
