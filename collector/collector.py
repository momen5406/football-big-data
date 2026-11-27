from api_client import FootballAPI

api = FootballAPI()

fixtures = api.get('fixtures', params={
  'date': '2026-11-26',
  'timezone': 'Africa/Cairo'
})

matches = fixtures['response']

print(f"Found {len(matches)} matches\n")

for match in matches[:10]:
  fixture = match['fixture']
  teams = match['teams']
  league = match['league']

  print(
        f"ID: {fixture['id']} | "
        f"{teams['home']['name']} vs {teams['away']['name']} | "
        f"{league['name']} | "
        f"Status: {fixture['status']['short']}"
    )