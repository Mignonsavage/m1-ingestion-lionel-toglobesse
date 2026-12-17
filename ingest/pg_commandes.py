import json
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg
from psycopg.rows import dict_row

if __package__ in (None, ""):
    ingest_dir = str(Path(__file__).resolve().parent)
    sys.path = [p for p in sys.path if p != ingest_dir]
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ingest.config import get_pg_dsn
from ingest.db import connect_oracle, get_checkpoint, set_checkpoint
from ingest.store import store_items, store_rejets
from ingest.validate import partition_commandes

SOURCE = "pg_commandes"
ENDPOINT = "shop.commandes"
TABLE = "commandes_raw"
REJETS_TABLE = "commandes_rejets"
BATCH_SIZE = 500
DEFAULT_WATERMARK = "1970-01-01T00:00:00+00:00"


def _as_utc_dt(value: datetime | str) -> datetime:
    """Convertit un datetime ou une chaîne ISO en datetime UTC."""
    if isinstance(value, datetime):
        dt = value
    else:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def fetch_between(
    pg_conn: psycopg.Connection,
    start: datetime | str,
    end: datetime | str,
) -> list[dict[str, Any]]:
    """Lit les commandes dont updated_at appartient à l'intervalle [start, end[."""
    start_dt = _as_utc_dt(start)
    end_dt = _as_utc_dt(end)
    with pg_conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """
            SELECT id, client_id, statut, montant, created_at, updated_at
            FROM commandes
            WHERE updated_at >= %s AND updated_at < %s
            ORDER BY updated_at, id
            """,
            (start_dt, end_dt),
        )
        return list(cur.fetchall())


def extract_between_to_file(
    start: datetime | str,
    end: datetime | str,
    out_path: str | Path,
    statuts: list[str] | None = None,
) -> str:
    """Extrait l'intervalle [start, end[ depuis PostgreSQL et écrit le brut en JSON."""
    with psycopg.connect(get_pg_dsn()) as pg_conn:
        items = fetch_between(pg_conn, start, end)
    if statuts is not None:
        allowed = set(statuts)
        items = [item for item in items if item.get("statut") in allowed]

    dest = Path(out_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(json.dumps(items, default=str), encoding="utf-8")
    return str(dest)


def validate_file(
    raw_path: str | Path,
    valid_path: str | Path,
    rejects_path: str | Path,
) -> dict[str, Any]:
    """Valide un fichier brut de commandes et sépare valides et rejets sur disque."""
    items = json.loads(Path(raw_path).read_text(encoding="utf-8"))
    valides, rejets = partition_commandes(items)

    Path(valid_path).parent.mkdir(parents=True, exist_ok=True)
    Path(valid_path).write_text(json.dumps(valides, default=str), encoding="utf-8")
    Path(rejects_path).write_text(json.dumps(rejets, default=str), encoding="utf-8")
    return {
        "valid": str(valid_path),
        "rejects": str(rejects_path),
        "n_valid": len(valides),
        "n_rejects": len(rejets),
    }


def load_staging_from_files(
    valid_path: str | Path,
    rejects_path: str | Path,
    run_id: str,
    endpoint: str = ENDPOINT,
) -> dict[str, int]:
    """Charge les fichiers validés et rejetés dans Oracle staging."""
    valides = json.loads(Path(valid_path).read_text(encoding="utf-8"))
    rejets = json.loads(Path(rejects_path).read_text(encoding="utf-8"))

    with connect_oracle() as oracle_conn:
        inserees, doublons = (
            store_items(
                oracle_conn,
                table=TABLE,
                source=SOURCE,
                endpoint=endpoint,
                items=valides,
                run_id=run_id,
                id_field="id",
            )
            if valides
            else (0, 0)
        )
        nb_rejets = store_rejets(
            oracle_conn,
            table=REJETS_TABLE,
            source=SOURCE,
            endpoint=endpoint,
            rejets=rejets,
            run_id=run_id,
        )

    return {"inseres": inserees, "doublons": doublons, "rejetes": nb_rejets}


def fetch_batch(pg_conn: psycopg.Connection, watermark: datetime, limit: int = BATCH_SIZE) -> list[dict[str, Any]]:
    """Lit un lot de commandes modifiées strictement après le watermark."""
    with pg_conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """
            SELECT id, client_id, statut, montant, created_at, updated_at
            FROM commandes
            WHERE updated_at > %s
            ORDER BY updated_at, id
            LIMIT %s
            """,
            (watermark, limit),
        )
        return list(cur.fetchall())


def ingest_batch_with_validation(
    oracle_conn: Any,
    items: list[dict[str, Any]],
    run_id: str,
    endpoint: str = ENDPOINT,
) -> tuple[int, int, int]:
    """Valide chaque ligne avant staging ; dirige les lignes invalides vers commandes_rejets."""
    valides, rejets = partition_commandes(items)
    inserees, doublons = (
        store_items(
            oracle_conn,
            table=TABLE,
            source=SOURCE,
            endpoint=endpoint,
            items=valides,
            run_id=run_id,
            id_field="id",
        )
        if valides
        else (0, 0)
    )
    nb_rejets = store_rejets(
        oracle_conn,
        table=REJETS_TABLE,
        source=SOURCE,
        endpoint=endpoint,
        rejets=rejets,
        run_id=run_id,
    )
    return inserees, doublons, nb_rejets


def run(pg_conn: psycopg.Connection, oracle_conn: Any, run_id: str) -> tuple[int, int, int]:
    """Extrait les commandes par lots de 500, valide avant staging et met à jour le watermark."""
    saved = get_checkpoint(oracle_conn, SOURCE)
    watermark = datetime.fromisoformat(saved) if saved else datetime.fromisoformat(DEFAULT_WATERMARK)

    total_lues = 0
    total_inserees = 0
    total_doublons = 0

    while True:
        batch = fetch_batch(pg_conn, watermark)
        if not batch:
            break

        total_lues += len(batch)
        inserees, doublons, nb_rejets = ingest_batch_with_validation(oracle_conn, batch, run_id)
        total_inserees += inserees
        total_doublons += doublons

        last_updated_at = batch[-1]["updated_at"]
        watermark = last_updated_at
        set_checkpoint(oracle_conn, SOURCE, last_updated_at.isoformat())
        print(
            f"lot : {len(batch)} lues, {inserees} insérées, "
            f"{doublons} doublons, {nb_rejets} rejetées, watermark={last_updated_at.isoformat()}"
        )

    return total_lues, total_inserees, total_doublons


if __name__ == "__main__":
    pg_dsn = get_pg_dsn()
    run_id = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"
    with psycopg.connect(pg_dsn) as pg_conn, connect_oracle() as oracle_conn:
        lues, inserees, doublons = run(pg_conn, oracle_conn, run_id)
    print(f"run {run_id} : {lues} lues, {inserees} insérées, {doublons} doublons")
