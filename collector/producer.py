import json

from confluent_kafka import Producer
from config import KAFKA_BOOTSTRAP_SERVERS, RAW_EVENTS_TOPIC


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