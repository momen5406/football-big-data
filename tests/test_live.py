
from collector.api_client import FootballAPI

api = FootballAPI()

data = api.get(
    "fixtures",
    params={"live": "all"}
)

matches = data["response"]

print(f"Live matches found: {len(matches)}")

for match in matches:
    fixture = match["fixture"]
    teams = match["teams"]

    print(
        f"{fixture['id']} | "
        f"{teams['home']['name']} vs "
        f"{teams['away']['name']} | "
        f"Status: {fixture['status']['short']}"
    )
