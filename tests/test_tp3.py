import oracledb

from ingest.pg_commandes import ingest_batch_with_validation
from ingest.validate import partition_commandes, validate_commande


class FakeTp3Cursor:
    def __init__(self, state: dict) -> None:
        self.state = state

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        return False

    def execute(self, sql: str, params=None) -> None:
        params = params or []
        upper = " ".join(sql.split()).upper()

        if upper.startswith("INSERT INTO COMMANDES_RAW"):
            key = (params[0], params[2], params[5])
            if key in self.state["raw_keys"]:
                raise oracledb.IntegrityError("ORA-00001: unique constraint violated")
            self.state["raw_keys"].add(key)
            self.state["raw_rows"].append(params)
            return

        if upper.startswith("INSERT INTO COMMANDES_REJETS"):
            self.state["rejets"].append(params)
            return

        raise AssertionError(f"Requête SQL inattendue : {sql}")


class FakeTp3Connection:
    def __init__(self) -> None:
        self.state = {"raw_keys": set(), "raw_rows": [], "rejets": []}
        self.commits = 0

    def cursor(self) -> FakeTp3Cursor:
        return FakeTp3Cursor(self.state)

    def commit(self) -> None:
        self.commits += 1


def test_regles_validation_commandes():
    valide = {
        "id": 10,
        "client_id": 5,
        "statut": "payee",
        "montant": "42.50",
        "created_at": "2026-12-17T08:00:00+00:00",
        "updated_at": "2026-12-17T08:05:00+00:00",
    }
    assert validate_commande(valide) == (True, None)

    invalide_client = {**valide, "client_id": None}
    ok, reason = validate_commande(invalide_client)
    assert not ok and "client_id" in reason

    invalide_montant = {**valide, "montant": "-10.00"}
    ok, reason = validate_commande(invalide_montant)
    assert not ok and "montant" in reason

    invalide_statut = {**valide, "statut": "invalide"}
    ok, reason = validate_commande(invalide_statut)
    assert not ok and "statut" in reason

    invalide_date = {**valide, "updated_at": "2026-12-17T07:00:00+00:00"}
    ok, reason = validate_commande(invalide_date)
    assert not ok and "updated_at" in reason


def test_rejets_avant_staging_et_conservation():
    lot = [
        {
            "id": 1,
            "client_id": 12,
            "statut": "livree",
            "montant": "99.00",
            "created_at": "2026-12-17T08:00:00+00:00",
            "updated_at": "2026-12-17T09:00:00+00:00",
        },
        {
            "id": 990001,
            "client_id": None,
            "statut": "payee",
            "montant": "10.00",
            "created_at": "2026-12-17T08:00:00+00:00",
            "updated_at": "2026-12-17T09:00:00+00:00",
        },
        {
            "id": 990002,
            "client_id": 12,
            "statut": "payee",
            "montant": "0",
            "created_at": "2026-12-17T08:00:00+00:00",
            "updated_at": "2026-12-17T09:00:00+00:00",
        },
    ]

    valides, rejets = partition_commandes(lot)
    assert len(valides) == 1
    assert len(rejets) == 2

    conn = FakeTp3Connection()
    ins, dup, nb_rej = ingest_batch_with_validation(conn, lot, "run-verif")
    assert (ins, dup, nb_rej) == (1, 0, 2)
    assert len(conn.state["raw_rows"]) == 1
    assert len(conn.state["rejets"]) == 2
