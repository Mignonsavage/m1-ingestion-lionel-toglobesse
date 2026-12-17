import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

if __package__ in (None, ""):
    ingest_dir = str(Path(__file__).resolve().parent)
    sys.path = [p for p in sys.path if p != ingest_dir]
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ingest.config import get_env_url
from ingest.db import connect_oracle
from ingest.http import fetch_json
from ingest.store import store_items

SOURCE = "open-meteo"
PARAMS = {"latitude": 48.85, "longitude": 2.35, "current": "temperature_2m,wind_speed_10m"}


def fetch(url: str) -> dict:
    """Appelle l'API Open-Meteo et renvoie la réponse brute."""
    return fetch_json(url, params=PARAMS, timeout=10)


def store(payload: dict, run_id: str, url: str) -> int:
    """Insère le payload tel quel dans staging.meteo_raw."""
    with connect_oracle() as conn:
        inserees, _ = store_items(
            conn,
            table="meteo_raw",
            source=SOURCE,
            endpoint=url,
            items=[payload],
            run_id=run_id,
            id_field=None,
        )
        return inserees


if __name__ == "__main__":
    api_url = get_env_url("METEO_API_URL")
    run_id = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"
    n = store(fetch(api_url), run_id, api_url)
    print(f"run {run_id} : {n} ligne insérée")
