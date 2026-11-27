import os
from pathlib import Path
from dotenv import load_dotenv

PROJECT_ROUTE = Path(__file__).resolve().parent.parent

load_dotenv(PROJECT_ROUTE / ".env")

API_KEY = os.getenv('API_FOOTBALL_KEY')

BASE_URL = 'https://v3.football.api-sports.io/'

HEADERS = {
  'x-apisports-key': API_KEY
}

KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
RAW_EVENTS_TOPIC = 'football.raw.events'