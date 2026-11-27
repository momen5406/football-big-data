# Kafka Raw Event Schema

**Document owner:** Data Collection  
**Kafka topic:** `football.raw.events`  
**Status:** Proposed — confirm with the NiFi team before implementation

## Purpose

This document defines the JSON message contract produced by the Python collector and consumed by Apache NiFi.

The collector publishes **one JSON message per football event**. All messages use the same flat structure, regardless of event type.

## Message structure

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
