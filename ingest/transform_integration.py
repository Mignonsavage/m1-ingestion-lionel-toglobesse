import json
import sys
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

if __package__ in (None, ""):
    ingest_dir = str(Path(__file__).resolve().parent)
    sys.path = [p for p in sys.path if p != ingest_dir]
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ingest.db import connect_integration
from ingest.validate import validate_commande


def _parse_dt(value: Any) -> datetime:
    """Parse un datetime ou une chaîne ISO en datetime UTC."""
    if isinstance(value, datetime):
        dt = value
    else:
        raw = str(value).strip()
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        dt = datetime.fromisoformat(raw)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def _parse_payload(raw_payload: Any) -> dict[str, Any]:
    """Convertit un payload Oracle JSON (dict ou str) en dictionnaire Python."""
    if isinstance(raw_payload, dict):
        return raw_payload
    return json.loads(str(raw_payload))


def select_latest_commandes(raw_rows: list[tuple[Any, Any, Any, Any]]) -> dict[int, dict[str, Any]]:
    """Déduplique les lignes staging en ne gardant que la dernière version de chaque commande_id."""
    latest: dict[int, dict[str, Any]] = {}

    for row_id, raw_payload, payload_hash, ingested_at in raw_rows:
        item = _parse_payload(raw_payload)
        ok, _ = validate_commande(item)
        if not ok:
            continue

        commande_id = int(item["id"])
        updated_at = _parse_dt(item["updated_at"])
        created_at = _parse_dt(item.get("created_at", updated_at))
        ingested_dt = _parse_dt(ingested_at)
        version_key = (updated_at, ingested_dt, int(row_id))

        current = latest.get(commande_id)
        if current is None or version_key > current["version_key"]:
            latest[commande_id] = {
                "version_key": version_key,
                "commande_id": commande_id,
                "client_id": int(item["client_id"]),
                "statut": str(item["statut"]),
                "montant": Decimal(str(item["montant"])),
                "created_at": created_at,
                "updated_at": updated_at,
                "source_payload_hash": str(payload_hash),
            }

    return latest


def run(conn: Any) -> tuple[int, int, int]:
    """Lit staging.commandes_raw, déduplique par commande_id et met à jour integration.commandes."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT id, payload, payload_hash, ingested_at "
            "FROM staging.commandes_raw"
        )
        raw_rows = list(cur.fetchall())

        latest = select_latest_commandes(raw_rows)

        cur.execute("SELECT commande_id, source_payload_hash FROM commandes")
        existing = {int(row[0]): str(row[1]) for row in cur.fetchall()}

        inserees = 0
        mises_a_jour = 0
        inchangees = 0

        for commande_id in sorted(latest):
            rec = latest[commande_id]
            prev_hash = existing.get(commande_id)

            if prev_hash is None:
                cur.execute(
                    """
                    INSERT INTO commandes
                        (commande_id, client_id, statut, montant, created_at, updated_at, source_payload_hash)
                    VALUES (:1, :2, :3, :4, :5, :6, :7)
                    """,
                    [
                        rec["commande_id"],
                        rec["client_id"],
                        rec["statut"],
                        rec["montant"],
                        rec["created_at"],
                        rec["updated_at"],
                        rec["source_payload_hash"],
                    ],
                )
                inserees += 1
            elif prev_hash != rec["source_payload_hash"]:
                cur.execute(
                    """
                    UPDATE commandes
                    SET client_id = :1,
                        statut = :2,
                        montant = :3,
                        created_at = :4,
                        updated_at = :5,
                        source_payload_hash = :6,
                        integrated_at = SYSTIMESTAMP
                    WHERE commande_id = :7
                    """,
                    [
                        rec["client_id"],
                        rec["statut"],
                        rec["montant"],
                        rec["created_at"],
                        rec["updated_at"],
                        rec["source_payload_hash"],
                        rec["commande_id"],
                    ],
                )
                mises_a_jour += 1
            else:
                inchangees += 1

    conn.commit()
    return inserees, mises_a_jour, inchangees


def run_integration() -> dict[str, int]:
    """Point d'entrée orchestrable pour calculer integration.commandes."""
    with connect_integration() as conn:
        inserees, mises_a_jour, inchangees = run(conn)
    return {"inseres": inserees, "mises_a_jour": mises_a_jour, "inchangees": inchangees}


if __name__ == "__main__":
    res = run_integration()
    print(f"integration commandes : {res['inseres']} insérées, {res['mises_a_jour']} mises à jour, {res['inchangees']} inchangées")
