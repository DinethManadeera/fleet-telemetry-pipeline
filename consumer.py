import json
import time
import psycopg2
from psycopg2.extras import execute_values
from confluent_kafka import Consumer, KafkaError

DB_CONFIG = {
    "host": "localhost",
    "database": "fleetdb",
    "user": "postgres",
    "password": "dineth@123"
}

KAFKA_CONFIG = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "fleet-enhanced-group",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": True
}

def process_and_flush(conn, cursor, telemetry_batch, alert_batch):
    try:
        # Batch write tracking points safely
        if telemetry_batch:
            telemetry_query = "INSERT INTO vehicle_telemetry (vehicle_id, timestamp, latitude, longitude, speed) VALUES %s"
            execute_values(cursor, telemetry_query, telemetry_batch)
        
        # Batch write alerts securely
        if alert_batch:
            alert_query = "INSERT INTO fleet_alerts (vehicle_id, alert_type, message, timestamp) VALUES %s"
            execute_values(cursor, alert_query, alert_batch)
            
        conn.commit()
        if telemetry_batch or alert_batch:
            print(f" Micro-batch flushed. Telemetry: {len(telemetry_batch)} | Alerts: {len(alert_batch)}")
    except Exception as e:
        conn.rollback()
        print(f" Batch transaction failed, rolling back parameters: {e}")

def main():
    conn = psycopg2.connect(**DB_CONFIG)
    cursor = conn.cursor()
    
    consumer = Consumer(KAFKA_CONFIG)
    consumer.subscribe(['fleet-telemetry'])
    
    telemetry_batch = []
    alert_batch = []
    last_flush = time.time()
    
    print(" Micro-batching Analytics & Alerts Consumer Online...")
    
    try:
        while True:
            msg = consumer.poll(0.05)
            if msg is not None:
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    print(f"Kafka connection drop: {msg.error()}")
                    continue

                try:
                    data = json.loads(msg.value().decode('utf-8'))
                    vid = data.get("vehicle_id")
                    ts = data.get("timestamp")
                    lat = data.get("latitude")
                    lon = data.get("longitude")
                    speed = float(data.get("speed", 0.0))
                    
                    if vid and ts and lat and lon:
                        telemetry_batch.append((vid, ts, lat, lon, speed))
                        
                        # Real-Time Incident / Alerts Engine Rule
                        if speed > 80.0:
                            alert_msg = f"Vehicle {vid} triggered radar flashing at {speed} km/h"
                            alert_batch.append((vid, 'SPEEDING', alert_msg, ts))
                except Exception as parse_err:
                    continue
            
            # Flush loop buffer evaluates boundary targets
            current_time = time.time()
            if len(telemetry_batch) >= 500 or (current_time - last_flush >= 1.0):
                if telemetry_batch or alert_batch:
                    process_and_flush(conn, cursor, telemetry_batch, alert_batch)
                    telemetry_batch.clear()
                    alert_batch.clear()
                last_flush = current_time
    except KeyboardInterrupt:
        print("\nStopping telemetry consumer worker safely...")
    finally:
        if telemetry_batch or alert_batch:
            process_and_flush(conn, cursor, telemetry_batch, alert_batch)
        consumer.close()
        cursor.close()
        conn.close()
        print(" Worker closed.")

if __name__ == "__main__":
    main()