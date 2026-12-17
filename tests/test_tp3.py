import json
from datetime import date, datetime, timezone
from decimal import Decimal

import oracledb

from ingest import transform_integration, transform_mart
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


class FakeIntegrationCursor:
    def __init__(self, state: dict) -> None:
        self.state = state
        self._rows = []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        return False

    def execute(self, sql: str, params=None) -> None:
        params = params or []
        upper = " ".join(sql.split()).upper()

        if "FROM STAGING.COMMANDES_RAW" in upper:
            self._rows = list(self.state["staging_rows"])
            return

        if upper.startswith("SELECT COMMANDE_ID, SOURCE_PAYLOAD_HASH FROM COMMANDES"):
            self._rows = [
                (cid, rec["source_payload_hash"])
                for cid, rec in self.state["integration"].items()
            ]
            return

        if upper.startswith("INSERT INTO COMMANDES"):
            cid = params[0]
            if cid in self.state["integration"]:
                raise oracledb.IntegrityError("ORA-00001: unique constraint violated")
            self.state["integration"][cid] = {
                "commande_id": cid,
                "client_id": params[1],
                "statut": params[2],
                "montant": params[3],
                "created_at": params[4],
                "updated_at": params[5],
                "source_payload_hash": params[6],
            }
            return

        if upper.startswith("UPDATE COMMANDES"):
            cid = params[6]
            self.state["integration"][cid].update(
                {
                    "client_id": params[0],
                    "statut": params[1],
                    "montant": params[2],
                    "created_at": params[3],
                    "updated_at": params[4],
                    "source_payload_hash": params[5],
                }
            )
            return

        raise AssertionError(f"Requête SQL inattendue : {sql}")

    def fetchall(self):
        return self._rows


class FakeIntegrationConnection:
    def __init__(self, staging_rows: list[tuple]) -> None:
        self.state = {"staging_rows": staging_rows, "integration": {}}
        self.commits = 0

    def cursor(self) -> FakeIntegrationCursor:
        return FakeIntegrationCursor(self.state)

    def commit(self) -> None:
        self.commits += 1


def test_integration_deduplication_et_idempotence():
    t0 = datetime(2026, 12, 17, 8, 0, 0, tzinfo=timezone.utc)
    t1 = datetime(2026, 12, 17, 9, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 12, 17, 10, 0, 0, tzinfo=timezone.utc)

    staging_rows = [
        (
            1,
            json.dumps({
                "id": 42,
                "client_id": 7,
                "statut": "payee",
                "montant": "50.00",
                "created_at": t0.isoformat(),
                "updated_at": t1.isoformat(),
            }),
            "hash-v1",
            t1,
        ),
        (
            2,
            json.dumps({
                "id": 42,
                "client_id": 7,
                "statut": "expediee",
                "montant": "50.00",
                "created_at": t0.isoformat(),
                "updated_at": t2.isoformat(),
            }),
            "hash-v2",
            t2,
        ),
    ]

    conn = FakeIntegrationConnection(staging_rows)
    ins1, upd1, unc1 = transform_integration.run(conn)
    assert (ins1, upd1, unc1) == (1, 0, 0)
    assert conn.state["integration"][42]["statut"] == "expediee"
    assert conn.state["integration"][42]["montant"] == Decimal("50.00")

    # Deuxième lancement immédiat : rien ne change
    ins2, upd2, unc2 = transform_integration.run(conn)
    assert (ins2, upd2, unc2) == (0, 0, 1)


class FakeMartCursor:
    def __init__(self, state: dict) -> None:
        self.state = state
        self._rows = []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        return False

    def execute(self, sql: str, params=None) -> None:
        params = params or []
        upper = " ".join(sql.split()).upper()

        if "FROM INTEGRATION.COMMANDES" in upper:
            self._rows = list(self.state["agg_rows"])
            return

        if upper.startswith("SELECT JOUR, NB_COMMANDES"):
            self._rows = [
                (jour, vals[0], vals[1], vals[2])
                for jour, vals in self.state["mart"].items()
            ]
            return

        if upper.startswith("INSERT INTO VENTES_PAR_JOUR"):
            jour = params[0]
            self.state["mart"][jour] = (params[1], params[2], params[3])
            return

        if upper.startswith("UPDATE VENTES_PAR_JOUR"):
            jour = params[3]
            self.state["mart"][jour] = (params[0], params[1], params[2])
            return

        raise AssertionError(f"Requête SQL inattendue : {sql}")

    def fetchall(self):
        return self._rows


class FakeMartConnection:
    def __init__(self, agg_rows: list[tuple]) -> None:
        self.state = {"agg_rows": agg_rows, "mart": {}}
        self.commits = 0

    def cursor(self) -> FakeMartCursor:
        return FakeMartCursor(self.state)

    def commit(self) -> None:
        self.commits += 1


def test_mart_calcul_et_idempotence():
    d1 = date(2026, 12, 16)
    d2 = date(2026, 12, 17)
    agg = [
        (d1, 50, Decimal("5000.00"), Decimal("100.00")),
        (d2, 10, Decimal("1200.00"), Decimal("120.00")),
    ]
    conn = FakeMartConnection(agg)

    ins1, upd1, unc1 = transform_mart.run(conn)
    assert (ins1, upd1, unc1) == (2, 0, 0)

    # Deuxième lancement : rien ne change
    ins2, upd2, unc2 = transform_mart.run(conn)
    assert (ins2, upd2, unc2) == (0, 0, 2)

    # Une mise à jour sur d2 ne met à jour que d2
    conn.state["agg_rows"] = [
        (d1, 50, Decimal("5000.00"), Decimal("100.00")),
        (d2, 11, Decimal("1350.00"), Decimal("122.73")),
    ]
    ins3, upd3, unc3 = transform_mart.run(conn)
    assert (ins3, upd3, unc3) == (0, 1, 1)
