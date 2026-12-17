import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

if __package__ in (None, ""):
    ingest_dir = str(Path(__file__).resolve().parent)
    sys.path = [p for p in sys.path if p != ingest_dir]
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ingest.db import connect_oracle
from ingest.pg_commandes import ingest_batch_with_validation


def build_fake_commandes() -> list[dict]:
    """Construit 4 fausses commandes violant chacune une règle de validation distincte."""
    return [
        {
            "id": 990001,
            "client_id": None,
            "statut": "payee",
            "montant": "49.90",
            "created_at": "2026-12-17T10:00:00+00:00",
            "updated_at": "2026-12-17T10:05:00+00:00",
        },
        {
            "id": 990002,
            "client_id": 42,
            "statut": "payee",
            "montant": "-15.00",
            "created_at": "2026-12-17T10:00:00+00:00",
            "updated_at": "2026-12-17T10:05:00+00:00",
        },
        {
            "id": 990003,
            "client_id": 42,
            "statut": "annulee_inconnue",
            "montant": "29.00",
            "created_at": "2026-12-17T10:00:00+00:00",
            "updated_at": "2026-12-17T10:05:00+00:00",
        },
        {
            "id": 990004,
            "client_id": 42,
            "statut": "expediee",
            "montant": "89.00",
            "created_at": "2026-12-17T10:10:00+00:00",
            "updated_at": "2026-12-17T09:50:00+00:00",
        },
    ]


if __name__ == "__main__":
    run_id = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"
    fake_items = build_fake_commandes()
    with connect_oracle() as conn:
        inserees, doublons, nb_rejets = ingest_batch_with_validation(
            conn,
            fake_items,
            run_id,
            endpoint="demo.fausses_commandes",
        )
        with conn.cursor() as cur:
            cur.execute(
                "SELECT external_id, reason FROM commandes_rejets WHERE run_id = :1 ORDER BY id",
                [run_id],
            )
            lignes_rejets = cur.fetchall()

    print(
        f"run {run_id} : {inserees} insérées, {doublons} doublons, {nb_rejets} rejetées"
    )
    for ext_id, reason in lignes_rejets:
        print(f"  rejet external_id={ext_id} -> {reason}")
