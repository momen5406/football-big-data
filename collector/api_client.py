import requests

from config import API_KEY, BASE_URL

class FootballAPI:
  def __init__(self):
    self.session = requests.Session()
    self.session.headers.update({'x-apisports-key': API_KEY})

  def get(self, endpoint, params=None):
    url = f"{BASE_URL}/{endpoint}"

    response = self.session.get(url, params=params, timeout=30)
    response.raise_for_status()

    data = response.json()

    if data.get('errors'):
      raise  Exception(f"API Error: {data['errors']}")

    return data