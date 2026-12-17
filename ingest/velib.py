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

SOURCE = "velib"


def fetch(url: str) -> list[dict]:
    """Appelle l'API Vélib' Métropole et renvoie la liste brute des stations."""
    return fetch_json(url, timeout=10)["data"]["stations"]


def store(items: list[dict], run_id: str, url: str) -> tuple[int, int]:
    """Insère chaque station dans velib_raw en ignorant les doublons (ORA-00001)."""
    with connect_oracle() as conn:
        return store_items(
            conn,
            table="velib_raw",
            source=SOURCE,
            endpoint=url,
            items=items,
            run_id=run_id,
            id_field="station_id",
        )


if __name__ == "__main__":
    api_url = get_env_url("VELIB_API_URL")
    run_id = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"
    inserees, doublons = store(fetch(api_url), run_id, api_url)
    print(f"run {run_id} : {inserees} insérées, {doublons} doublons")
