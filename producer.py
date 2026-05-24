import json
import time
import random
from datetime import datetime
from confluent_kafka import Producer

# Define where your local Docker Kafka broker is listening
KAFKA_CONF = {
    'bootstrap.servers': 'localhost:9092',
    'client.id': 'python-mock-device-producer'
}

TOPIC_NAME = 'unstructured_data'


def delivery_report(err, msg):
    """ Optional callback to confirm the message landed in Kafka successfully """
    if err is not None:
        print(f"❌ Message delivery failed: {err}")
    else:
        print(f"✅ Sent: {msg.value().decode('utf-8')} to partition [{msg.partition()}]")


def generate_mock_device_payload():
    """ Generates unstructured mock data matching your Spark processing schema """
    devices = ["Sensor-Alpha", "Sensor-Beta", "Gateway-Main", "Node-Core"]
    statuses = ["ONLINE", "OFFLINE", "MAINTENANCE", "ERROR"]

    return {
        "id": f"dev-{random.randint(1000, 9999)}",
        "device_name": random.choice(devices),
        "status": random.choice(statuses),
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    }


if __name__ == "__main__":
    producer = Producer(KAFKA_CONF)
    print(f"🚀 Starting mock device data stream to Kafka topic: '{TOPIC_NAME}'...")
    print("Press Ctrl+C to stop generating data.")

    try:
        while True:
            # 1. Generate fake JSON payload
            payload = generate_mock_device_payload()

            # 2. Serialize to string/bytes
            json_payload = json.dumps(payload)

            # 3. Produce asynchronously to Kafka
            producer.produce(
                topic=TOPIC_NAME,
                value=json_payload.encode('utf-8'),
                callback=delivery_report
            )

            # Flush internal buffer pool
            producer.poll(0)

            # Wait 1 second before sending the next one
            time.sleep(1)

    except KeyboardInterrupt:
        print("\nStopping data generation...")
    finally:
        # Guarantee all outstanding messages are completely delivered
        producer.flush()
        print("Producer gracefully closed.")
