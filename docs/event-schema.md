# Kafka Raw Event Schema

**Document owner:** Data Collection  
**Kafka topic:** `football.raw.events`  
**Status:** Implemented

## Purpose

This document defines the JSON message contract produced by the Python collector and consumed by Apache NiFi.

The collector publishes **one JSON message per football event**. All messages follow the same flat structure, regardless of event type.

## Message Structure

Each Kafka message contains the following 17 fields:

```json
{
  "fixture_id": 1492461,
  "event_minute": 70,
  "extra_minute": null,
  "team_id": 131,
  "team_name": "Corinthians",
  "home_team_id": 1062,
  "home_team_name": "Atletico-MG",
  "away_team_id": 131,
  "away_team_name": "Corinthians",
  "team_side": "away",
  "event_type": "Goal",
  "event_detail": "Normal Goal",
  "player_id": 380435,
  "player_name": "Kaio César",
  "assist_player_id": 5987,
  "assist_player_name": "Fabrizio Angileri",
  "comments": null
}
```

## Field Definitions

| Field | Data Type | Nullable | Description |
|---|---|---|---|
| `fixture_id` | Integer | No | Unique match identifier |
| `event_minute` | Integer | No | Minute when the event occurred |
| `extra_minute` | Integer | Yes | Additional time within the event minute |
| `team_id` | Integer | No | ID of the team associated with the event |
| `team_name` | String | No | Name of the team associated with the event |
| `home_team_id` | Integer | No | Home team identifier |
| `home_team_name` | String | No | Home team name |
| `away_team_id` | Integer | No | Away team identifier |
| `away_team_name` | String | No | Away team name |
| `team_side` | String | No | Indicates whether the event belongs to the home or away team |
| `event_type` | String | No | Main event type: Goal, Card, subst, or Var |
| `event_detail` | String | No | Detailed event description |
| `player_id` | Integer | Yes | ID of the player involved |
| `player_name` | String | Yes | Name of the player involved |
| `assist_player_id` | Integer | Yes | ID of the assisting player, when available |
| `assist_player_name` | String | Yes | Name of the assisting player, when available |
| `comments` | String | Yes | Additional event comments |

## Nullability Rules

The following fields may contain `null` values:

- `extra_minute`
- `player_id`
- `player_name`
- `assist_player_id`
- `assist_player_name`
- `comments`

All other fields are expected to contain values.

A nullable field does not necessarily contain null in every message; it only means that the field can be absent or have a null value.

## Event Types

The collector preserves the original event type values returned by the API:

| Event Type | Description |
|---|---|
| `Goal` | Goal-related events |
| `Card` | Yellow and red card events |
| `subst` | Substitution events |
| `Var` | Video Assistant Referee events |

## Data Format and Publishing Rules

- Format: JSON
- Encoding: UTF-8
- Message structure: One JSON object per Kafka message
- Kafka message key: `fixture_id`
- Kafka topic: `football.raw.events`
- The raw topic preserves the original event values before NiFi transformations.

## Downstream Processing

Apache NiFi consumes messages from `football.raw.events` and performs validation and transformations.

The processed event may include additional fields or normalized values, such as:

- Normalized event type values.
- `half`, derived from `event_minute`.
- Default values for selected nullable fields, where required by the processing rules.

These transformations belong to the processed event schema and do not change the raw event contract.

## Dataset Snapshot

The current collected dataset contains:

- **710 football events**
- **54 unique fixtures**
- **17 raw fields**
- **0 exact duplicate records**

These figures describe the current dataset snapshot and may change as more matches are collected.