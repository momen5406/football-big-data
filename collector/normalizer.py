def normalize_event(fixture, event):
  fixture_id = fixture["fixture"]["id"]

  home = fixture["teams"]["home"]
  away = fixture["teams"]["away"]

  team = event.get("team") or {}

  team_side = (
      "home" if team.get("id") == home.get("id")
      else "away" if team.get("id") == away.get("id")
      else None
  )

  time = event.get('time') or {}
  player = event.get('player') or {}
  assist = event.get('assist') or {}

  return {
        "fixture_id": fixture_id,
        "event_minute": time.get("elapsed"),
        "extra_minute": time.get("extra"),
        "team_id": team.get("id"),
        "team_name": team.get("name"),
        "home_team_id": home.get("id"),
        "home_team_name": home.get("name"),
        "away_team_id": away.get("id"),
        "away_team_name": away.get("name"),
        "team_side": team_side,
        "event_type": event.get("type"),
        "event_detail": event.get("detail"),
        "player_id": player.get("id"),
        "player_name": player.get("name"),
        "assist_player_id": assist.get("id"),
        "assist_player_name": assist.get("name"),
        "comments": event.get("comments")
    }
