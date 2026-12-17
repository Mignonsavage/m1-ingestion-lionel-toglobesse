from datetime import datetime, timezone

import oracledb
import pytest
import requests
import responses

from ingest import github_issues, pg_commandes
from ingest.http import get_with_retry
from ingest.store import store_items


class FakeCursor:
    """Faux curseur Oracle en mémoire simulant staging, contraintes UNIQUE et checkpoints."""

    def __init__(self, state: dict) -> None:
        self.state = state
        self._last_row = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        return False

    def execute(self, sql: str, params=None) -> None:
        params = params or []
        upper = " ".join(sql.split()).upper()

        if upper.startswith("INSERT INTO"):
            # params = [source, endpoint, external_id, run_id, raw, payload_hash]
            key = (params[0], params[2], params[5])
            if key in self.state["seen_keys"]:
                raise oracledb.IntegrityError("ORA-00001: unique constraint violated")
            self.state["seen_keys"].add(key)
            self.state["rows"].append(params)
            return

        if upper.startswith("SELECT CURSOR_VALUE FROM CHECKPOINTS"):
            val = self.state["checkpoints"].get(params[0])
            self._last_row = (val,) if val is not None else None
            return

        if upper.startswith("MERGE INTO CHECKPOINTS"):
            connector, cursor_value = params[0], params[1]
            self.state["checkpoints"][connector] = cursor_value
            self.state["checkpoint_history"].append(cursor_value)
            return

        raise AssertionError(f"Requête SQL inattendue dans FakeCursor : {sql}")

    def fetchone(self):
        return self._last_row


class FakeConnection:
    """Faux objet connexion Oracle pour les tests sans base."""

    def __init__(self) -> None:
        self.state = {
            "seen_keys": set(),
            "rows": [],
            "checkpoints": {},
            "checkpoint_history": [],
        }
        self.commits = 0

    def cursor(self) -> FakeCursor:
        return FakeCursor(self.state)

    def commit(self) -> None:
        self.commits += 1


@responses.activate
def test_pagination_deux_pages():
    page1_url = "https://api.github.com/repos/org/repo/issues?page=1"
    page2_url = "https://api.github.com/repos/org/repo/issues?page=2"

    responses.add(
        responses.GET,
        page1_url,
        json=[{"id": 101, "title": "Issue 1"}, {"id": 102, "title": "Issue 2"}],
        headers={"Link": f'<{page2_url}>; rel="next"', "X-RateLimit-Remaining": "4999"},
        status=200,
    )
    responses.add(
        responses.GET,
        page2_url,
        json=[{"id": 103, "title": "Issue 3"}],
        headers={"X-RateLimit-Remaining": "4998"},
        status=200,
    )

    conn = FakeConnection()
    inserees, doublons = github_issues.run(conn, page1_url, token=None, run_id="run-1")

    assert (inserees, doublons) == (3, 0)
    assert len(responses.calls) == 2
    assert conn.state["checkpoint_history"] == [page2_url, None]
    assert conn.state["checkpoints"]["github_issues"] is None


@responses.activate
def test_retry_429_puis_succes(monkeypatch):
    sleeps: list[float] = []
    monkeypatch.setattr("ingest.http.time.sleep", lambda s: sleeps.append(s))

    url = "https://api.github.com/repos/org/repo/issues"
    responses.add(responses.GET, url, status=429, headers={"Retry-After": "2"}, json={"message": "rate limit"})
    responses.add(responses.GET, url, status=200, json=[{"id": 1}])

    resp = get_with_retry(url, max_attempts=5)

    assert resp.status_code == 200
    assert len(responses.calls) == 2
    assert sleeps == [2.0]


@responses.activate
def test_401_jamais_reesaye(monkeypatch):
    sleeps: list[float] = []
    monkeypatch.setattr("ingest.http.time.sleep", lambda s: sleeps.append(s))

    url = "https://api.github.com/repos/org/repo/issues"
    responses.add(responses.GET, url, status=401, json={"message": "Bad credentials"})

    with pytest.raises(requests.HTTPError, match="Bad credentials"):
        get_with_retry(url, max_attempts=5)

    assert len(responses.calls) == 1
    assert sleeps == []


@responses.activate
def test_abandon_apres_max_tentatives(monkeypatch):
    sleeps: list[float] = []
    monkeypatch.setattr("ingest.http.time.sleep", lambda s: sleeps.append(s))

    url = "https://api.github.com/repos/org/repo/issues"
    for _ in range(5):
        responses.add(responses.GET, url, status=503, json={"message": "Service Unavailable"})

    with pytest.raises(requests.HTTPError, match="503"):
        get_with_retry(url, max_attempts=5, base_delay=1.0, max_delay=60.0)

    assert len(responses.calls) == 5
    assert len(sleeps) == 4
    assert all(0 < s <= 60.0 for s in sleeps)


def test_comptage_doublons_store():
    conn = FakeConnection()
    batch_1 = [{"id": 1, "etat": "open"}, {"id": 2, "etat": "open"}]
    batch_2 = [{"id": 1, "etat": "open"}, {"id": 2, "etat": "closed"}]

    ins1, dup1 = store_items(conn, "github_issues_raw", "github_issues", "https://api.test", batch_1, "r1")
    ins2, dup2 = store_items(conn, "github_issues_raw", "github_issues", "https://api.test", batch_2, "r2")

    assert (ins1, dup1) == (2, 0)
    assert (ins2, dup2) == (1, 1)
    assert conn.commits == 2


@responses.activate
def test_reprise_apres_panne_checkpoint():
    page1_url = "https://api.github.com/repos/org/repo/issues?page=1"
    page2_url = "https://api.github.com/repos/org/repo/issues?page=2"

    conn = FakeConnection()
    conn.state["checkpoints"]["github_issues"] = page2_url

    responses.add(responses.GET, page2_url, json=[{"id": 201}], status=200)

    inserees, doublons = github_issues.run(conn, page1_url, token=None, run_id="run-reprise")

    assert (inserees, doublons) == (1, 0)
    assert len(responses.calls) == 1
    assert responses.calls[0].request.url == page2_url
    assert conn.state["checkpoints"]["github_issues"] is None


def test_extraction_incrementale_watermark(monkeypatch):
    t1 = datetime(2026, 12, 17, 7, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 12, 17, 7, 5, 0, tzinfo=timezone.utc)

    batches = [
        [
            {"id": 1, "client_id": 10, "statut": "payee", "montant": "42.00", "updated_at": t1},
            {"id": 2, "client_id": 11, "statut": "creee", "montant": "19.90", "updated_at": t2},
        ],
        [],
    ]
    seen_watermarks: list[datetime] = []

    def fake_fetch_batch(_pg_conn, watermark, limit=500):
        seen_watermarks.append(watermark)
        return batches.pop(0) if batches else []

    monkeypatch.setattr(pg_commandes, "fetch_batch", fake_fetch_batch)
    oracle_conn = FakeConnection()

    lues1, ins1, dup1 = pg_commandes.run(None, oracle_conn, "run-pg-1")
    lues2, ins2, dup2 = pg_commandes.run(None, oracle_conn, "run-pg-2")

    assert (lues1, ins1, dup1) == (2, 2, 0)
    assert (lues2, ins2, dup2) == (0, 0, 0)
    assert oracle_conn.state["checkpoints"]["pg_commandes"] == t2.isoformat()
    assert seen_watermarks[-1] == t2
