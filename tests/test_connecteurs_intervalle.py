import json
from datetime import datetime, timezone
from types import SimpleNamespace

import responses

from ingest import github_issues, pg_commandes
from ingest.config import resolve_interval


class FakePgCursor:
    def __init__(self, rows: list[dict]) -> None:
        self.rows = rows
        self.executed_sql: str | None = None
        self.executed_params: tuple | None = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        return False

    def execute(self, sql: str, params=None) -> None:
        self.executed_sql = sql
        self.executed_params = params

    def fetchall(self) -> list[dict]:
        return self.rows


class FakePgConnection:
    def __init__(self, rows: list[dict]) -> None:
        self.cursor_obj = FakePgCursor(rows)

    def cursor(self, row_factory=None) -> FakePgCursor:
        return self.cursor_obj


def test_pg_fetch_between_passe_intervalle_exact():
    start = datetime(2026, 12, 10, 0, 0, 0, tzinfo=timezone.utc)
    end = datetime(2026, 12, 11, 0, 0, 0, tzinfo=timezone.utc)
    expected_rows = [{"id": 10, "updated_at": start}]
    pg_conn = FakePgConnection(expected_rows)

    rows = pg_commandes.fetch_between(pg_conn, start, end)

    assert rows == expected_rows
    assert "updated_at >= %s AND updated_at < %s" in pg_conn.cursor_obj.executed_sql
    assert pg_conn.cursor_obj.executed_params == (start, end)


@responses.activate
def test_github_fetch_since_passe_date_et_pagine():
    since = datetime(2026, 12, 10, 0, 0, 0, tzinfo=timezone.utc)
    base_url = "https://api.github.com/repos/org/repo/issues?state=open&per_page=100"
    page1_expected = "https://api.github.com/repos/org/repo/issues?state=open&per_page=100&since=2026-12-10T00%3A00%3A00Z"
    page2_url = "https://api.github.com/repos/org/repo/issues?page=2&since=2026-12-10T00%3A00%3A00Z"

    responses.add(
        responses.GET,
        page1_expected,
        json=[{"id": 1}, {"id": 2}],
        headers={"Link": f'<{page2_url}>; rel="next"', "X-RateLimit-Remaining": "4999"},
        status=200,
    )
    responses.add(
        responses.GET,
        page2_url,
        json=[{"id": 3}],
        headers={"X-RateLimit-Remaining": "4998"},
        status=200,
    )

    items = github_issues.fetch_since(base_url, token=None, since=since)

    assert [i["id"] for i in items] == [1, 2, 3]
    assert len(responses.calls) == 2
    assert "since=2026-12-10T00%3A00%3A00Z" in responses.calls[0].request.url


def test_validate_file_separe_valides_et_rejets(tmp_path):
    raw_path = tmp_path / "commandes.raw.json"
    valid_path = tmp_path / "commandes.valid.json"
    rejects_path = tmp_path / "commandes.rejects.json"

    raw_items = [
        {
            "id": 1,
            "client_id": 2,
            "statut": "payee",
            "montant": "25.50",
            "created_at": "2026-12-10T08:00:00+00:00",
            "updated_at": "2026-12-10T08:05:00+00:00",
        },
        {
            "id": 2,
            "client_id": 3,
            "statut": "invalide",
            "montant": "25.50",
            "created_at": "2026-12-10T08:00:00+00:00",
            "updated_at": "2026-12-10T08:05:00+00:00",
        },
    ]
    raw_path.write_text(json.dumps(raw_items), encoding="utf-8")

    summary = pg_commandes.validate_file(raw_path, valid_path, rejects_path)

    assert summary["n_valid"] == 1
    assert summary["n_rejects"] == 1
    assert len(json.loads(valid_path.read_text(encoding="utf-8"))) == 1
    assert len(json.loads(rejects_path.read_text(encoding="utf-8"))) == 1


def test_resolve_interval_backfill_et_trigger_manuel():
    s = datetime(2026, 12, 10, 0, 0, 0, tzinfo=timezone.utc)
    e = datetime(2026, 12, 11, 0, 0, 0, tzinfo=timezone.utc)
    assert resolve_interval({"data_interval_start": s, "data_interval_end": e}) == (s, e)

    # Trigger manuel Airflow 3 avec intervalle nul (start == end) mais logical_date fourni
    now_dt = datetime(2026, 12, 17, 15, 30, 0, tzinfo=timezone.utc)
    logical = datetime(2026, 12, 15, 0, 0, 0, tzinfo=timezone.utc)
    start_m, end_m = resolve_interval({
        "data_interval_start": now_dt,
        "data_interval_end": now_dt,
        "logical_date": logical,
        "dag_run": SimpleNamespace(run_after=now_dt),
    })
    assert start_m == datetime(2026, 12, 15, 0, 0, 0, tzinfo=timezone.utc)
    assert end_m == datetime(2026, 12, 16, 0, 0, 0, tzinfo=timezone.utc)
