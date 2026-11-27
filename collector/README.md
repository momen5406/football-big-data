# Football Data Collector

The collector is responsible for retrieving football match events from the API-Football API, normalizing the raw data into a consistent JSON structure, and publishing events to Apache Kafka.

It provides the data ingestion layer of the Live Football Scores Analysis project.

## 1. Data Flow

```text
API-Football
     |
     v
FootballAPI (api_client.py)
     |
     v
Live Collector (live_collector.py)
     |
     v
Normalizer (normalizer.py)
     |
     v
Kafka Producer (producer.py)
     |
     v
Kafka Topic: football.raw.events
```

## 2. File Structure

| File | Responsibility |
|---|---|
| `config.py` | Loads environment variables and stores API and Kafka configuration. |
| `api_client.py` | Handles HTTP requests to API-Football and checks API errors. |
| `collector.py` | Retrieves football fixtures for a specified date. |
| `live_collector.py` | Monitors a selected live match and publishes its events to Kafka. |
| `normalizer.py` | Converts API event objects into a consistent 17-field JSON structure. |
| `producer.py` | Publishes normalized events to the Kafka raw topic. |

## 3. Configuration

The collector requires an API-Football API key.

Create a `.env` file in the project root:

```env
API_FOOTBALL_KEY=your_api_key_here
```

The API key is loaded automatically by `config.py`.

**Never commit your `.env` file to GitHub.**

## 4. Installation

From the project root, activate your virtual environment and install dependencies:

```bash
pip install -r requirements.txt
```

Required packages:

- `requests`
- `python-dotenv`
- `confluent-kafka`

Make sure Docker and the Kafka container are running and that the raw topic exists:

```text
football.raw.events
```

## 5. Finding a Live Match

Before running the live collector, you need a valid fixture ID.

Use the helper script:

```bash
python tests/test_live.py
```

It retrieves currently live matches and displays their fixture IDs, team names, and match statuses.

Example:

```text
1636231 | Beşiktaş vs Hapoel Beer Sheva | Status: HT
```

Choose a currently live fixture ID.

## 6. Running the Live Collector

Open `collector/live_collector.py` and set the fixture ID:

```python
FIXTURE_ID = 1636231
```

Start the collector:

```bash
python collector/live_collector.py
```

The collector:

1. Retrieves the selected fixture information.
2. Requests its match events every 120 seconds.
3. Normalizes each event.
4. Publishes newly detected events to Kafka.
5. Avoids republishing events already seen during the current execution.

Stop the collector using `Ctrl+C`.

**Note:** The current implementation monitors one fixture at a time. It initially publishes all events already recorded for that fixture, then publishes newly detected events during subsequent checks.

## 7. Normalized Event Schema

Every published event contains 17 fields:

| Field | Description |
|---|---|
| `fixture_id` | Unique match identifier. |
| `event_minute` | Minute when the event occurred. |
| `extra_minute` | Additional time, if available. |
| `team_id` | ID of the team associated with the event. |
| `team_name` | Name of that team. |
| `home_team_id` | Home team ID. |
| `home_team_name` | Home team name. |
| `away_team_id` | Away team ID. |
| `away_team_name` | Away team name. |
| `team_side` | `home` or `away`. |
| `event_type` | Original event category. |
| `event_detail` | Event description. |
| `player_id` | ID of the primary event player. |
| `player_name` | Name of the primary event player. |
| `assist_player_id` | ID of the associated player, if available. |
| `assist_player_name` | Name of the associated player. |
| `comments` | Additional event information. |

Missing values are represented as JSON `null`.

### Special Cases

- **Substitutions:** `player` represents the outgoing player, while `assist_player` represents the incoming player.
- **Cards:** Player information may occasionally be missing.
- **VAR:** Original event types and details are preserved.
- **Team side:** Identifies whether the event belongs to the home or away team.

For the complete schema and data contract, see [`docs/event-schema.md`](../docs/event-schema.md).

## 8. Kafka Integration

The collector publishes messages using the following configuration:

| Setting | Value |
|---|---|
| Bootstrap server | `localhost:9092` |
| Topic | `football.raw.events` |
| Message format | JSON |
| Message key | `fixture_id` (string) |

The collector does not perform the ETL process. It publishes raw, normalized events for the NiFi component to clean and transform.

## 9. Testing

Helper scripts are located in the project's root `tests/` directory.

Examples:

```bash
python tests/test_live.py
python tests/test_live_events.py
```

These scripts help verify API connectivity, inspect match events, validate normalization, and test Kafka publishing.

Some tests make real API requests and consume API quota.

## 10. Current Limitations

- Only one fixture is monitored per collector execution.
- Events already recorded are published on the first poll.
- Duplicate detection is maintained in memory and resets when the collector restarts.
- The collector does not automatically stop when a match finishes.
- API polling interval is currently 120 seconds.

These limitations can be addressed in future improvements.