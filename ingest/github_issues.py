import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

if __package__ in (None, ""):
    ingest_dir = str(Path(__file__).resolve().parent)
    sys.path = [p for p in sys.path if p != ingest_dir]
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ingest.config import get_github_config
from ingest.db import connect_oracle, get_checkpoint, set_checkpoint
from ingest.http import get_with_retry
from ingest.store import store_items

SOURCE = "github_issues"
TABLE = "github_issues_raw"


def build_headers(token: str | None) -> dict[str, str]:
    """Construit les en-têtes HTTP GitHub sans inclure de secret en dur."""
    headers = {"Accept": "application/vnd.github+json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    return headers


def fetch_page(url: str, headers: dict[str, str]) -> tuple[list[dict[str, Any]], str | None, str | None]:
    """Récupère une page GitHub, l'URL suivante (Link next) et le quota restant."""
    resp = get_with_retry(url, headers=headers, timeout=15)
    items = resp.json()
    next_link = resp.links.get("next", {})
    next_url = next_link.get("url") if isinstance(next_link, dict) else None
    quota = resp.headers.get("X-RateLimit-Remaining")
    return items, next_url, quota


def run(conn: Any, start_url: str, token: str | None, run_id: str) -> tuple[int, int]:
    """Pagine jusqu'au bout avec commit + checkpoint après chaque page et reprise après panne."""
    headers = build_headers(token)
    saved_cursor = get_checkpoint(conn, SOURCE)
    next_url: str | None = saved_cursor or start_url
    if saved_cursor:
        print(f"Reprise depuis le checkpoint : {saved_cursor}")

    total_inserees = 0
    total_doublons = 0

    while next_url:
        current_url = next_url
        items, next_url, quota = fetch_page(current_url, headers)
        quota_str = f", quota={quota}" if quota is not None else ""
        print(f"page {current_url} : {len(items)} objets{quota_str}")

        inserees, doublons = store_items(
            conn,
            table=TABLE,
            source=SOURCE,
            endpoint=current_url,
            items=items,
            run_id=run_id,
            id_field="id",
        )
        total_inserees += inserees
        total_doublons += doublons

        # Commit d'abord (fait dans store_items), puis mise à jour du checkpoint
        set_checkpoint(conn, SOURCE, next_url)

    return total_inserees, total_doublons


if __name__ == "__main__":
    cfg = get_github_config()
    run_id = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"
    with connect_oracle() as oracle_conn:
        inserees, doublons = run(oracle_conn, cfg["url"] or "", cfg["token"], run_id)
    print(f"run {run_id} : {inserees} insérées, {doublons} doublons")
