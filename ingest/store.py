import hashlib
import json
from typing import Any

import oracledb

ALLOWED_TABLES = frozenset({
    "meteo_raw",
    "velib_raw",
    "github_issues_raw",
    "commandes_raw",
})
ALLOWED_REJECT_TABLES = frozenset({
    "commandes_rejets",
})


def compute_payload_hash(payload: Any) -> tuple[str, str]:
    """Sérialise un objet en JSON canonique et renvoie (json_str, sha256_hex)."""
    raw = json.dumps(payload, sort_keys=True, default=str)
    payload_hash = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    return raw, payload_hash


def store_items(
    conn: Any,
    table: str,
    source: str,
    endpoint: str,
    items: list[dict[str, Any]],
    run_id: str,
    id_field: str | None = "id",
) -> tuple[int, int]:
    """Insère un lot d'objets dans staging.<table> avec un seul curseur et un seul commit final."""
    if table not in ALLOWED_TABLES:
        raise ValueError(f"Table staging non autorisée : {table}")

    inserees = 0
    doublons = 0

    with conn.cursor() as cur:
        for item in items:
            raw, payload_hash = compute_payload_hash(item)
            try:
                if id_field is None:
                    cur.execute(
                        f"INSERT INTO {table} (source, endpoint, run_id, payload, payload_hash) "
                        "VALUES (:1, :2, :3, :4, :5)",
                        [source, endpoint, run_id, raw, payload_hash],
                    )
                else:
                    external_id = str(item[id_field])
                    cur.execute(
                        f"INSERT INTO {table} "
                        "(source, endpoint, external_id, run_id, payload, payload_hash) "
                        "VALUES (:1, :2, :3, :4, :5, :6)",
                        [source, endpoint, external_id, run_id, raw, payload_hash],
                    )
                inserees += 1
            except oracledb.IntegrityError as exc:
                if "ORA-00001" in str(exc):
                    doublons += 1
                else:
                    raise
    conn.commit()

    return inserees, doublons


def store_rejets(
    conn: Any,
    table: str,
    source: str,
    endpoint: str,
    rejets: list[dict[str, Any]],
    run_id: str,
) -> int:
    """Enregistre les lignes rejetées avec leur motif dans staging.commandes_rejets."""
    if table not in ALLOWED_REJECT_TABLES:
        raise ValueError(f"Table de rejets non autorisée : {table}")
    if not rejets:
        return 0

    inserted = 0
    with conn.cursor() as cur:
        for rej in rejets:
            raw, _ = compute_payload_hash(rej["item"])
            cur.execute(
                f"INSERT INTO {table} "
                "(source, endpoint, external_id, run_id, reason, payload) "
                "VALUES (:1, :2, :3, :4, :5, :6)",
                [
                    source,
                    endpoint,
                    rej.get("external_id"),
                    run_id,
                    str(rej["reason"])[:500],
                    raw,
                ],
            )
            inserted += 1
    conn.commit()

    return inserted
