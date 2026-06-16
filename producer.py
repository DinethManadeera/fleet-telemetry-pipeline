import json
import time
import math
import glob
import pandas as pd
from datetime import datetime
from confluent_kafka import Producer

# Initialize Kafka Producer
producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "queue.buffering.max.messages": 100000  # Give it breathing room for 10k files
})

# Keep track of last known state to calculate speed dynamically
# Format: { vehicle_id: (lat, lon, datetime_obj) }
vehicle_state = {}

def haversine(lon1, lat1, lon2, lat2):
    R = 6371.0  # Earth radius in km
    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)
    a = (
        math.sin(dlat / 2) ** 2
        + math.cos(math.radians(lat1))
        * math.cos(math.radians(lat2))
        * math.sin(dlon / 2) ** 2
    )
    c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))
    return R * c

def delivery_report(err, msg):
    if err is not None:
        print(f"❌ Message delivery failed: {err}")

# Load all 10,000+ text tracking assets
files = glob.glob("data/*.txt")
print(f"🚀 Found {len(files)} vehicle logs. Commencing streaming data ingestion...")

# Instead of completing one truck entirely, a robust production simulator streams 
# chronologically, but for a local test, we iterate your files gracefully:
for file_path in files:
    # Safely extract vehicle ID matching OS paths cleanly
    vehicle_id = file_path.replace("\\", "/").split("/")[-1].replace(".txt", "")
    print(f"📦 Streaming Data Log: Vehicle {vehicle_id}")

    try:
        df = pd.read_csv(
            file_path,
            header=None,
            names=["vehicle_id", "timestamp", "longitude", "latitude"]
        )
        df = df.sort_values("timestamp")
    except Exception as e:
        print(f"⚠ Skipping malformed file {file_path}: {e}")
        continue

    for _, row in df.iterrows():
        vid = str(vehicle_id)
        
        # Match data mapping explicitly
        lon = float(row["longitude"])
        lat = float(row["latitude"])
        
        try:
            t = datetime.strptime(str(row["timestamp"]), "%Y-%m-%d %H:%M:%S")
        except ValueError:
            continue

        speed = 0.0

        if vid in vehicle_state:
            prev_lat, prev_lon, prev_time = vehicle_state[vid]
            
            # Pass correctly to match haversine signature: (lon1, lat1, lon2, lat2)
            dist = haversine(prev_lon, prev_lat, lon, lat)
            dt = (t - prev_time).total_seconds()

            if dt > 0:
                speed = round((dist / dt) * 3600, 2)
                if speed > 130:  # GPS Noise spike filter
                    speed = 50.0
        
        # Update cache status memory state
        vehicle_state[vid] = (lat, lon, t)

        payload = {
            "vehicle_id": vid,
            "timestamp": t.isoformat(),
            "latitude": lat,
            "longitude": lon,
            "speed": speed
        }

        # Ship to Kafka cluster broker topic
        producer.produce(
            "fleet-telemetry",
            key=vid,
            value=json.dumps(payload).encode("utf-8"),
            callback=delivery_report
        )
        
        # Poll events regularly to free producer memory queues
        producer.poll(0)
        
    # Optional throttle to prevent choking your local disk I/O when processing 10k items
    time.sleep(0.01)

# Ensure everything left gets pushed out cleanly
producer.flush()
print(" Finished streaming all vehicle logs!")