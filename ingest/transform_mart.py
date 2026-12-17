import sys
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

if __package__ in (None, ""):
    ingest_dir = str(Path(__file__).resolve().parent)
    sys.path = [p for p in sys.path if p != ingest_dir]
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ingest.db import connect_mart


def _as_date(value: Any) -> date:
    """Normalise un datetime/date Oracle en objet date Python."""
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value)[:10])


def _q2(value: Any) -> Decimal:
    """Arrondit un montant à deux décimales exactes pour la comparaison."""
    return Decimal(str(value)).quantize(Decimal("0.01"))


def run(conn: Any) -> tuple[int, int, int]:
    """Calcule ventes_par_jour depuis integration.commandes sans réécrire les jours inchangés."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT TRUNC(created_at AT TIME ZONE 'UTC') AS jour,
                   COUNT(*) AS nb_commandes,
                   SUM(montant) AS montant_total,
                   ROUND(AVG(montant), 2) AS montant_moyen
            FROM integration.commandes
            GROUP BY TRUNC(created_at AT TIME ZONE 'UTC')
            ORDER BY jour
            """
        )
        aggregated = [
            (
                _as_date(row[0]),
                int(row[1]),
                _q2(row[2]),
                _q2(row[3]),
            )
            for row in cur.fetchall()
        ]

        cur.execute(
            "SELECT jour, nb_commandes, montant_total, montant_moyen FROM ventes_par_jour"
        )
        existing = {
            _as_date(row[0]): (int(row[1]), _q2(row[2]), _q2(row[3]))
            for row in cur.fetchall()
        }

        inserees = 0
        mises_a_jour = 0
        inchangees = 0

        for jour, nb_cmd, total, moyenne in aggregated:
            prev = existing.get(jour)
            if prev is None:
                cur.execute(
                    """
                    INSERT INTO ventes_par_jour
                        (jour, nb_commandes, montant_total, montant_moyen)
                    VALUES (:1, :2, :3, :4)
                    """,
                    [jour, nb_cmd, total, moyenne],
                )
                inserees += 1
            elif prev != (nb_cmd, total, moyenne):
                cur.execute(
                    """
                    UPDATE ventes_par_jour
                    SET nb_commandes = :1,
                        montant_total = :2,
                        montant_moyen = :3,
                        updated_at = SYSTIMESTAMP
                    WHERE jour = :4
                    """,
                    [nb_cmd, total, moyenne, jour],
                )
                mises_a_jour += 1
            else:
                inchangees += 1

    conn.commit()
    return inserees, mises_a_jour, inchangees


def run_mart() -> dict[str, int]:
    """Point d'entrée orchestrable pour calculer mart.ventes_par_jour."""
    with connect_mart() as conn:
        inserees, mises_a_jour, inchangees = run(conn)
    return {"inseres": inserees, "mises_a_jour": mises_a_jour, "inchangees": inchangees}


if __name__ == "__main__":
    res = run_mart()
    print(f"mart ventes_par_jour : {res['inseres']} insérées, {res['mises_a_jour']} mises à jour, {res['inchangees']} inchangées")
