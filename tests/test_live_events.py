
import json

from collector.api_client import FootballAPI
from collector.normalizer import normalize_event

api = FootballAPI()

# Find currently live matches
data = api.get("fixtures", params={"live": "all"})
matches = data["response"]

# Select one match from the live list
fixture_id = 1621091

fixture = next(
    (match for match in matches
     if match["fixture"]["id"] == fixture_id),
    None
)

if fixture is None:
    print("Match is no longer live. Run test_live.py again.")
    raise SystemExit

# Fetch its events
events_data = api.get(
    "fixtures/events",
    params={"fixture": fixture_id}
)

events = events_data["response"]

print(f"Match: {fixture['teams']['home']['name']} vs "
      f"{fixture['teams']['away']['name']}")
print(f"Events found: {len(events)}")

if events:
    normalized = normalize_event(fixture, events[0])
    print(json.dumps(normalized, indent=4, ensure_ascii=False))
