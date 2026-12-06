import hashlib
import json
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

import oracledb
import requests

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ingest.config import get_db_config

SOURCE = "velib"
URL = "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status.json"


def fetch() -> list[dict]:
    """Appelle l'API Vélib' Métropole et renvoie la liste brute des stations."""
    resp = requests.get(URL, timeout=10)
    resp.raise_for_status()
    return resp.json()["data"]["stations"]


def store(items: list[dict], run_id: str) -> tuple[int, int]:
    """Insère chaque station dans velib_raw en ignorant les doublons (ORA-00001)."""
    db = get_db_config()
    inserees = 0
    doublons = 0

    with oracledb.connect(**db) as conn:
        with conn.cursor() as cur:
            for item in items:
                external_id = str(item["station_id"])
                raw = json.dumps(item, sort_keys=True)
                payload_hash = hashlib.sha256(raw.encode("utf-8")).hexdigest()
                try:
                    cur.execute(
                        "INSERT INTO velib_raw "
                        "(source, endpoint, external_id, run_id, payload, payload_hash) "
                        "VALUES (:1, :2, :3, :4, :5, :6)",
                        [SOURCE, URL, external_id, run_id, raw, payload_hash],
                    )
                    inserees += 1
                except oracledb.IntegrityError as exc:
                    if "ORA-00001" in str(exc):
                        doublons += 1
                    else:
                        raise
        conn.commit()

    return inserees, doublons


if __name__ == "__main__":
    run_id = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"
    inserees, doublons = store(fetch(), run_id)
    print(f"run {run_id} : {inserees} insérées, {doublons} doublons")
