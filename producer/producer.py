import time
import json
from pathlib import Path

from confluent_kafka import Producer


KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
RAW_EVENTS_TOPIC = "football.raw.events"


class FootballKafkaProducer:
  def __init__(self):
    self.producer = Producer({
      'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS
    })

  def publish_event(self, event):
    self.producer.produce(
      topic=RAW_EVENTS_TOPIC,
      key=str(event['fixture_id']),
      value=json.dumps(event, ensure_ascii=False)
    )

  def flush(self):
    remaining = self.producer.flush(timeout=30)

    if remaining:
      raise RuntimeError(f"{remaining} messages were not delivered")


if __name__ == "__main__":
  project_folder = Path(__file__).resolve().parent.parent
  json_file = project_folder / "data" / "football_events.json"

  with json_file.open(encoding="utf-8-sig") as file:
    events = json.load(file)

  print(f"Loaded {len(events)} events")
  print(f"First event: {events[0]['event_type']}")
  
  producer = FootballKafkaProducer()

  try:
    for number, event in enumerate(events, start=1):
      producer.publish_event(event)

      print(
          f"Queued {number}/{len(events)} | "
          f"{event['event_minute']}' | {event['team_name']} | {event['event_type']}"
      )

      if number < len(event):
        time.sleep(2)

  finally:
    producer.flush()