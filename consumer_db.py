import json
from confluent_kafka import Consumer, KafkaError
import psycopg2

# PostgreSQL connection
conn = psycopg2.connect(
    host="localhost",
    database="fleetdb",
    user="postgres",
    password="dineth@123"   # change if your password is different
)

cur = conn.cursor()

# Kafka configuration
config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'fleet-db-group',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(config)
consumer.subscribe(['fleet-telemetry'])

print("📥 Consumer DB started...")

try:
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            else:
                print(msg.error())
                break

        data = json.loads(msg.value().decode('utf-8'))

        cur.execute("""
            INSERT INTO vehicle_telemetry
            (vehicle_id, timestamp, latitude, longitude, speed)
            VALUES (%s, %s, %s, %s, %s)
        """, (
            data['vehicle_id'],
            data['timestamp'],
            data['latitude'],
            data['longitude'],
            data['speed']
        ))

        conn.commit()

        print(
            f"💾 Saved Vehicle {data['vehicle_id']} "
            f"Speed={data['speed']}"
        )

except KeyboardInterrupt:
    print("\nStopping...")

finally:
    consumer.close()
    cur.close()
    conn.close()