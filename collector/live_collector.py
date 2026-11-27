import json
import time
import hashlib

from api_client import FootballAPI
from normalizer import normalize_event
from producer import FootballKafkaProducer


POLL_INTERVAL = 120
FIXTURE_ID = 1648809


def event_fingerprint(event):
  serialized = json.dumps(
    event,
    sort_keys=True,
    ensure_ascii=False
  )

  return hashlib.sha256(
    serialized.encode("utf-8")
  ).hexdigest()


api = FootballAPI()
kafka = FootballKafkaProducer()

fixture_data = api.get(
  "fixtures",
  params={"id": FIXTURE_ID}
)

if not fixture_data["response"]:
    raise RuntimeError("Fixture not found.")

fixture = fixture_data["response"][0]

home = fixture["teams"]["home"]["name"]
away = fixture["teams"]["away"]["name"]

print(f"Collecting: {home} vs {away}")
print("Press Ctrl+C to stop.\n")

seen_events = set()

try:
    while True:
        data = api.get(
            "fixtures/events",
            params={"fixture": FIXTURE_ID}
        )

        events = data["response"]
        new_events = 0

        for event in events:
            fingerprint = event_fingerprint(event)

            if fingerprint in seen_events:
                continue

            normalized = normalize_event(fixture, event)

            kafka.publish_event(normalized)
            seen_events.add(fingerprint)
            new_events += 1

            print(
                f"NEW EVENT | "
                f"{normalized['event_minute']}' | "
                f"{normalized['team_name']} | "
                f"{normalized['event_type']} - "
                f"{normalized['event_detail']}"
            )

        kafka.flush()

        print(
            f"Checked {len(events)} events. "
            f"New events: {new_events}"
        )

        time.sleep(POLL_INTERVAL)

except KeyboardInterrupt:
    print("\nStopping collector...")

finally:
    kafka.flush()
    print("Collector stopped.")