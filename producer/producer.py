from kafka import KafkaProducer
import json
import time
from pathlib import Path

# Kafka topic
topic = "football.raw.events"

<<<<<<< Updated upstream
# football.processed.events
=======
>>>>>>> Stashed changes
# Dataset path
file_path = Path(__file__).resolve().parent.parent / "data" / "football_events.json"

# Create Kafka Producer
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8")
)

try:
    # Read the events
    with open(file_path, encoding="utf-8-sig") as f:
        events = json.load(f)

    print("Total events:", len(events))

    # Send events one by one
    for number, event in enumerate(events, start=1):
        producer.send(topic, key=str(event["fixture_id"]).encode("utf-8"), value=event)
        print(f"Sent {number}/{len(events)} | {event['event_minute']}' | {event['team_name']} | {event['event_type']}")

        # Wait 2 seconds before the next event
        if number < len(events):
            time.sleep(0.05)

    # Make sure all messages are sent
    producer.flush()

finally:
    producer.close()

print("All events sent successfully!")
