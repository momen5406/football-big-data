# Football event replay producer

Run this producer to replay a saved match during the offline demo. It reads the JSON array in [football_events.json](../data/football_events.json) in file order and publishes each event as a separate JSON message to `football.raw.events`. The Kafka key is the fixture ID as a string, so events from the same match share a key. Each run starts at the first event and publishes the match again.

## Run the demo

Use PowerShell from the project root with Docker Desktop running. Before going offline, install the Python dependencies into the project virtual environment and download the Docker images:

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
docker compose pull
```

Start the services, create the raw topic if needed, and run the producer:

```powershell
docker compose up -d
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic football.raw.events --partitions 3 --replication-factor 1
.\.venv\Scripts\python.exe producer\producer.py
```

The Python process connects from Windows at `localhost:9092`. The Kafka command runs inside Docker and uses `kafka:29092`. To demonstrate downstream processing as events arrive, start the project's [NiFi flow](../Nifi/README.md) before launching the producer.

## What to expect

The included match starts with a Birkirkara goal in minute 27. The first three console lines are:

```text
Loaded 14 events
First event: Goal
Queued 1/14 | 27' | Birkirkara | Goal
```

`Queued` means the producer handed the event to its local Kafka client. At shutdown, the script waits up to 30 seconds for outstanding messages and raises an error if any remain queued.

**Timing detail.** The current loop checks `number < len(event)`, where `len(event)` counts fields in the current record. With this 14-event, 17-field dataset, it sleeps for two seconds after every event, including the last. For a pause only between events, the condition in [producer.py](producer.py) would be `number < len(events)`.

## Use another match

Supply a nonempty JSON array at `data/football_events.json`. Each element should follow the project's [raw event schema](../docs/event-schema.md). The producer reads `fixture_id` for the Kafka key and `event_minute`, `team_name`, and `event_type` for its console output. It serializes the entire event, including null fields. The replay reads from disk and requires no API key.
