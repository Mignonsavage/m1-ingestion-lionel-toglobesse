import json
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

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


def build_url_with_since(base_url: str, since: datetime | str) -> str:
    """Ajoute le paramètre ISO-8601 `since` à l'URL de départ GitHub."""
    if isinstance(since, datetime):
        dt = since
    else:
        dt = datetime.fromisoformat(str(since).replace("Z", "+00:00"))
    dt_utc = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    parsed = urlparse(base_url)
    params = dict(parse_qsl(parsed.query, keep_blank_values=True))
    params["since"] = dt_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    return urlunparse(parsed._replace(query=urlencode(params)))


def fetch_page(url: str, headers: dict[str, str]) -> tuple[list[dict[str, Any]], str | None, str | None]:
    """Récupère une page GitHub, l'URL suivante (Link next) et le quota restant."""
    resp = get_with_retry(url, headers=headers, timeout=15)
    items = resp.json()
    next_link = resp.links.get("next", {})
    next_url = next_link.get("url") if isinstance(next_link, dict) else None
    quota = resp.headers.get("X-RateLimit-Remaining")
    return items, next_url, quota


def fetch_since(start_url: str, token: str | None, since: datetime | str) -> list[dict[str, Any]]:
    """Récupère toutes les issues mises à jour depuis `since` en suivant toute la pagination."""
    headers = build_headers(token)
    next_url: str | None = build_url_with_since(start_url, since)
    all_items: list[dict[str, Any]] = []

    while next_url:
        items, next_url, quota = fetch_page(next_url, headers)
        all_items.extend(items)
        print(f"github page : {len(items)} objets, quota={quota}")

    return all_items


def extract_since_to_file(
    start_url: str,
    since: datetime | str,
    out_path: str | Path,
    token: str | None = None,
) -> str:
    """Extrait les issues depuis `since` et écrit la liste brute sur disque."""
    resolved_token = token if token is not None else get_github_config().get("token")
    items = fetch_since(start_url, resolved_token, since)
    dest = Path(out_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(json.dumps(items), encoding="utf-8")
    return str(dest)


def load_staging_from_file(raw_path: str | Path, endpoint: str, run_id: str) -> dict[str, int]:
    """Charge un fichier JSON d'issues GitHub dans staging.github_issues_raw."""
    items = json.loads(Path(raw_path).read_text(encoding="utf-8"))
    if not items:
        return {"inseres": 0, "doublons": 0}
    with connect_oracle() as conn:
        inserees, doublons = store_items(
            conn,
            table=TABLE,
            source=SOURCE,
            endpoint=endpoint,
            items=items,
            run_id=run_id,
            id_field="id",
        )
    return {"inseres": inserees, "doublons": doublons}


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
