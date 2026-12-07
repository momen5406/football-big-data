import os
import json
import time
from pathlib import Path

import requests
from dotenv import load_dotenv


# ==========================================
# 1. Configuration
# ==========================================

load_dotenv()

API_KEY = os.getenv("API_FOOTBALL_KEY")

BASE_URL = "https://v3.football.api-sports.io"
HEADERS = {"x-apisports-key": API_KEY}

# Dates to collect finished matches
DATES = [ "2026-12-07", "2026-12-06", "2026-12-05" ]

# Maximum API requests per execution
MAX_REQUESTS = 100

# Delay between successful fixture requests
REQUEST_DELAY = 6

# Maximum retries for rate-limit errors
MAX_RETRIES = 3

# Output file
PROJECT_FOLDER = Path(__file__).resolve().parent.parent
OUTPUT_FILE = PROJECT_FOLDER / "data" / "football_events.json"

requests_used = 0


# ==========================================
# 2. API Request Function
# ==========================================

def get(endpoint, params):

    global requests_used

    for attempt in range(MAX_RETRIES):

        if requests_used >= MAX_REQUESTS:
            raise RuntimeError("Reached MAX_REQUESTS limit.")

        requests_used += 1

        try:
            response = requests.get(
                f"{BASE_URL}/{endpoint}",
                headers=HEADERS,
                params=params,
                timeout=30
            )

        except requests.RequestException as error:
            if attempt == MAX_RETRIES - 1:
                raise RuntimeError(f"Network error: {error}")

            wait_seconds = 10 * (attempt + 1)

            print(f"Network error. Retrying in {wait_seconds} seconds...")
            time.sleep(wait_seconds)
            continue

        # Rate limit handling
        if response.status_code == 429:

            print("Rate limit reached!")

            retry_after = response.headers.get("Retry-After")

            try:
                wait_seconds = int(retry_after) if retry_after else 60
            except ValueError:
                wait_seconds = 60

            if attempt == MAX_RETRIES - 1:
                raise RuntimeError("Maximum retries reached for HTTP 429.")

            print(f"Waiting {wait_seconds} seconds before retry...")
            time.sleep(wait_seconds)
            continue

        response.raise_for_status()

        data = response.json()

        if data.get("errors"):
            raise ValueError(data["errors"])

        return data["response"]

    raise RuntimeError("API request failed.")


# ==========================================
# 3. Convert API Event to Project Schema
# ==========================================

def convert(match, event):

    home = match["teams"]["home"]
    away = match["teams"]["away"]

    team_id = event["team"]["id"]

    return {
        "fixture_id": match["fixture"]["id"],

        "event_minute": event["time"]["elapsed"],
        "extra_minute": event["time"]["extra"],

        "team_id": team_id,
        "team_name": event["team"]["name"],

        "home_team_id": home["id"],
        "home_team_name": home["name"],

        "away_team_id": away["id"],
        "away_team_name": away["name"],

        "team_side": (
            "home" if team_id == home["id"] else "away"
        ),

        "event_type": event["type"],
        "event_detail": event["detail"],

        "player_id": event["player"]["id"],
        "player_name": event["player"]["name"],

        "assist_player_id": event["assist"]["id"],
        "assist_player_name": event["assist"]["name"],

        "comments": event["comments"]
    }


# ==========================================
# 4. Save Events
# ==========================================

def save_events(events):

    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

    with open(OUTPUT_FILE, "w", encoding="utf-8") as file:
        json.dump(
            events,
            file,
            ensure_ascii=False,
            indent=2
        )


# ==========================================
# 5. Load Existing Events
# ==========================================

if not API_KEY:
    raise SystemExit(
        "API_FOOTBALL_KEY is missing. Add it to your .env file."
    )

events = []

if OUTPUT_FILE.exists():

    with open(OUTPUT_FILE, encoding="utf-8-sig") as file:
        events = json.load(file)

done_fixtures = {
    event["fixture_id"]
    for event in events
}

print(
    f"Already have {len(events)} events "
    f"from {len(done_fixtures)} matches"
)


# ==========================================
# 6. Collect Finished Fixtures
# ==========================================

new_fixtures = []

for date in DATES:

    if requests_used >= MAX_REQUESTS:
        print("Request limit reached. Stopping fixture collection.")
        break

    try:

        matches = get(
            "fixtures",
            {
                "date": date,
                "status": "FT"
            }
        )

    except (ValueError, RuntimeError) as error:

        print(f"{date}: skipped -> {error}")
        continue

    fresh = [
        match
        for match in matches
        if match["fixture"]["id"] not in done_fixtures
    ]

    new_fixtures.extend(fresh)

    print(
        f"{date}: {len(matches)} finished matches, "
        f"{len(fresh)} new"
    )

    time.sleep(REQUEST_DELAY)


# Remove duplicate fixtures
unique_fixtures = {
    match["fixture"]["id"]: match
    for match in new_fixtures
}

new_fixtures = list(unique_fixtures.values())


# ==========================================
# 7. Download Events One Fixture at a Time
# ==========================================

for index, fixture in enumerate(new_fixtures):

    if requests_used >= MAX_REQUESTS:
        print("Reached MAX_REQUESTS. Stopping.")
        break

    fixture_id = fixture["fixture"]["id"]

    try:

        details = get(
            "fixtures",
            {
                "id": fixture_id
            }
        )

        if not details:
            print(f"No details returned for fixture {fixture_id}")
            continue

        match = details[0]

        api_events = match.get("events") or []

        if not api_events:
            print(f"No events for fixture {fixture_id}")
            continue

        new_events = [
            convert(match, event)
            for event in api_events
        ]

        events.extend(new_events)

        done_fixtures.add(fixture_id)

        # Save immediately after every successful fixture
        save_events(events)

        print(
            f"Downloaded fixture {fixture_id} "
            f"| {len(new_events)} events "
            f"| total events: {len(events)} "
            f"| progress: {index + 1}/{len(new_fixtures)}"
        )

        time.sleep(REQUEST_DELAY)

    except RuntimeError as error:

        print(f"Stopped at fixture {fixture_id}: {error}")
        break

    except ValueError as error:

        print(f"Fixture {fixture_id} skipped: {error}")
        continue

    except requests.HTTPError as error:

        print(f"HTTP error for fixture {fixture_id}: {error}")
        break


# ==========================================
# 8. Sort and Final Save
# ==========================================

events.sort(
    key=lambda event: (
        event["fixture_id"],
        event["event_minute"] or 0,
        event["extra_minute"] or 0
    )
)

save_events(events)


# ==========================================
# 9. Final Summary
# ==========================================

print("\n========== COLLECTION SUMMARY ==========")

print(f"Total events: {len(events)}")
print(f"Total matches: {len(done_fixtures)}")
print(f"API requests used: {requests_used}")
print(f"Saved file: {OUTPUT_FILE}")

print("========================================")
