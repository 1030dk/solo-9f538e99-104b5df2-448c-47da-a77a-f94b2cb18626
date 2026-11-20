"""End-to-end tests for the prepared-plan diagnosis.

Same setup as ``test_drill.py``: requires ``TEST_DATABASE_URL`` pointing at a
throwaway PostgreSQL where the suite can CREATE ROLE / CREATE DATABASE.
"""

from __future__ import annotations

import os
import re
import sys
import time
from urllib.parse import urlsplit, urlunsplit

import psycopg
import pytest
from fastapi.testclient import TestClient

ADMIN_URL = os.environ.get("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(
    not ADMIN_URL, reason="TEST_DATABASE_URL not set; real-database tests skipped"
)

ROLE = "plan_diag_test"
PASSWORD = "plan_diag_test"
DB = "plan_diag_test"

LARGE = "checkout-hub"
SMALL = "edge-auth"


def _provision() -> str:
    assert ADMIN_URL
    with psycopg.connect(ADMIN_URL, autocommit=True) as conn:
        # Connections left behind by the app under test would block the drop.
        conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
            "WHERE datname = %s AND pid <> pg_backend_pid()",
            (DB,),
        )
        conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        try:
            conn.execute(f"CREATE ROLE {ROLE} LOGIN PASSWORD '{PASSWORD}'")
        except psycopg.errors.DuplicateObject:
            pass
        conn.execute(f"CREATE DATABASE {DB} OWNER {ROLE}")
        conn.execute(f"GRANT CREATE, USAGE ON SCHEMA public TO {ROLE}")
    parts = urlsplit(ADMIN_URL)
    return urlunsplit(parts._replace(path=f"/{DB}"))


@pytest.fixture(scope="module")
def database_url() -> str:
    global _APP_URL
    _APP_URL = _provision()
    return _APP_URL


@pytest.fixture()
def web(database_url, monkeypatch):
    monkeypatch.setenv("DATABASE_URL", database_url)
    monkeypatch.setenv("BLOCK_CONFIRM_SECONDS", "5")
    monkeypatch.setenv("RELEASE_WAIT_SECONDS", "10")
    monkeypatch.setenv("REFUSED_WAIT_SECONDS", "1")
    for name in list(sys.modules):
        if name.startswith("app."):
            del sys.modules[name]
    import importlib

    import app.config
    import app.db
    import app.drill
    import app.main
    import app.plans

    importlib.reload(app.config)
    importlib.reload(app.db)
    app.drill = importlib.reload(app.drill)
    app.plans = importlib.reload(app.plans)
    app.main = importlib.reload(app.main)
    client = TestClient(app.main.app)
    with client:
        yield client, app.plans.store
    app.plans.store.shutdown()
    app.drill.store.shutdown()


def _start(client, service: str, generic: float = 30, custom: float = 30) -> str:
    res = client.post(
        "/plans/start",
        data={
            "service": service,
            "generic_timeout": str(generic),
            "custom_timeout": str(custom),
        },
        follow_redirects=False,
    )
    assert res.status_code == 303, res.text
    return res.headers["location"].rsplit("/", 1)[-1]


def _plan(client, plan_id: str) -> dict:
    res = client.get(f"/api/plans/{plan_id}")
    assert res.status_code == 200, res.text
    return res.json()["plan"]


def _token(client, plan_id: str) -> str:
    html = client.get(f"/plans/{plan_id}").text
    match = re.search(r'name="token" value="([^"]+)"', html)
    assert match, "token not found in page"
    return match.group(1)


def _sessions(plan_id: str) -> list[tuple]:
    with psycopg.connect(app_url(), autocommit=True) as conn:
        return conn.execute(
            "SELECT pid, state FROM pg_stat_activity "
            "WHERE pid <> pg_backend_pid() AND application_name LIKE %s",
            (f"%plans:round:{plan_id}",),
        ).fetchall()


def _count(service: str) -> int:
    with psycopg.connect(app_url(), autocommit=True) as conn:
        return conn.execute(
            "SELECT count(*) FROM deployment WHERE service_name = %s", (service,)
        ).fetchone()[0]


def app_url() -> str:
    """Connection string for the freshly provisioned application database."""
    assert _APP_URL is not None
    return _APP_URL


_APP_URL: str | None = None


def _catalog(client) -> list[dict]:
    return client.get("/api/plans/does-not-exist").json()["services"]


def test_generic_runs_first_and_custom_waits_for_the_user(web):
    client, store = web
    plan_id = _start(client, SMALL, generic=30, custom=30)

    plan = _plan(client, plan_id)
    assert plan["status"] == "awaiting_continue"
    assert plan["service"] == SMALL
    assert plan["generic"]["status"] == "ok"
    assert plan["generic"]["returned_rows"] == _count(SMALL)
    assert plan["generic"]["snapshot_rows_match"] is True
    assert plan["generic"]["shared_hit_blocks"] is not None
    assert plan["generic"]["shared_read_blocks"] is not None
    assert plan["generic"]["plan_text"]
    # The custom path has not run yet: nothing was executed for it.
    assert plan["custom"] is None
    assert plan["can_continue"] is True
    assert plan["can_sample"] is True
    assert plan["session"]["alive"] is True
    assert len(_sessions(plan_id)) == 1
    store.shutdown()


def test_forcing_switches_plan_mode_and_snapshot_stays_fixed(web):
    client, store = web
    plan_id = _start(client, LARGE, generic=60, custom=60)
    plan = _plan(client, plan_id)
    generic = plan["generic"]
    assert generic["plan_mode"] == "generic"
    assert generic["plan_mode_verified"] is True
    assert generic["snapshot_unchanged"] is True

    before = _count(LARGE)
    res = client.post(
        f"/api/plans/{plan_id}/sample", data={"token": _token(client, plan_id)}
    )
    assert res.status_code == 200, res.text
    plan = res.json()["plan"]
    assert _count(LARGE) == before + 1
    assert plan["sample"]["count_after"] == before + 1
    assert plan["sample"]["snapshot_service_records"] == before

    res = client.post(
        f"/api/plans/{plan_id}/continue", data={"token": _token(client, plan_id)}
    )
    assert res.status_code == 200, res.text
    plan = res.json()["plan"]
    assert plan["status"] == "completed"
    custom = plan["custom"]
    assert custom["status"] == "ok"
    assert custom["plan_mode"] == "custom"
    assert custom["plan_mode_verified"] is True
    assert custom["snapshot_unchanged"] is True
    # The committed sample is in the table but NOT in this round's snapshot.
    assert custom["returned_rows"] == before
    assert custom["snapshot_rows_match"] is True
    assert custom["snapshot_id"] == generic["snapshot_id"]
    assert plan["snapshot"]["service_records"] == before
    assert _count(LARGE) == before + 1
    store.shutdown()


def test_sample_is_visible_to_the_next_round(web):
    client, store = web
    first = _start(client, SMALL)
    before = _count(SMALL)
    client.post(f"/api/plans/{first}/sample", data={"token": _token(client, first)})
    client.post(f"/api/plans/{first}/continue", data={"token": _token(client, first)})

    second = _start(client, SMALL)
    plan = _plan(client, second)
    assert plan["snapshot"]["service_records"] == before + 1
    assert plan["generic"]["returned_rows"] == before + 1
    store.shutdown()


def test_a_timed_out_path_is_flagged_and_the_other_path_still_runs(web):
    client, store = web
    plan_id = _start(client, LARGE, generic=0.001, custom=60)
    plan = _plan(client, plan_id)
    snapshot_rows = plan["snapshot"]["service_records"]
    assert plan["generic"]["status"] == "timeout"
    assert "超时" in plan["generic"]["error"] or "取消" in plan["generic"]["error"]
    assert plan["status"] == "awaiting_continue"
    snapshot_generic = plan["generic"]["snapshot_id"]
    assert snapshot_generic == plan["snapshot"]["id"]

    res = client.post(
        f"/api/plans/{plan_id}/continue", data={"token": _token(client, plan_id)}
    )
    assert res.status_code == 200, res.text
    plan = res.json()["plan"]
    assert plan["custom"]["status"] == "ok"
    assert plan["custom"]["returned_rows"] == snapshot_rows
    assert plan["custom"]["snapshot_id"] == snapshot_generic
    assert plan["custom"]["snapshot_unchanged"] is True
    assert plan["status"] == "completed"
    store.shutdown()


def test_cancel_releases_the_session_but_keeps_the_sample(web):
    client, store = web
    plan_id = _start(client, SMALL)
    token = _token(client, plan_id)
    before = _count(SMALL)
    client.post(f"/api/plans/{plan_id}/sample", data={"token": token})
    assert _sessions(plan_id)

    res = client.post(f"/api/plans/{plan_id}/cancel", data={"token": token})
    assert res.status_code == 200, res.text
    plan = res.json()["plan"]
    assert plan["status"] == "cancelled"
    assert plan["session"]["released_at"]
    assert plan["session"]["release_verified"] is True
    assert _sessions(plan_id) == []
    assert _count(SMALL) == before + 1
    # Cancelled rounds cannot be continued.
    again = client.post(f"/api/plans/{plan_id}/continue", data={"token": token})
    assert again.status_code == 409
    store.shutdown()


def test_completion_releases_the_session(web):
    client, store = web
    plan_id = _start(client, SMALL)
    token = _token(client, plan_id)
    res = client.post(f"/api/plans/{plan_id}/continue", data={"token": token})
    plan = res.json()["plan"]
    assert plan["status"] == "completed"
    assert plan["session"]["release_verified"] is True
    assert _sessions(plan_id) == []
    again = client.post(f"/api/plans/{plan_id}/continue", data={"token": token})
    assert again.status_code == 409
    store.shutdown()


def test_restart_releases_sessions_and_old_pages_are_rejected(web):
    client, store = web
    old_id = _start(client, SMALL)
    old_token = _token(client, old_id)
    store.reset("simulated restart")
    assert _sessions(old_id) == []

    new_id = _start(client, SMALL)
    new_token = _token(client, new_id)
    assert new_id != old_id

    stale = client.post(f"/api/plans/{old_id}/continue", data={"token": old_token})
    assert stale.status_code in (403, 410)
    wrong = client.post(f"/api/plans/{new_id}/continue", data={"token": old_token})
    assert wrong.status_code == 403
    assert _plan(client, new_id)["status"] == "awaiting_continue"
    ok = client.post(f"/api/plans/{new_id}/continue", data={"token": new_token})
    assert ok.status_code == 200
    store.shutdown()


def test_sample_only_between_the_two_runs_and_only_once(web):
    client, store = web
    plan_id = _start(client, SMALL)
    token = _token(client, plan_id)
    first = client.post(f"/api/plans/{plan_id}/sample", data={"token": token})
    assert first.status_code == 200
    second = client.post(f"/api/plans/{plan_id}/sample", data={"token": token})
    assert second.status_code == 409

    client.post(f"/api/plans/{plan_id}/continue", data={"token": token})
    after = client.post(f"/api/plans/{plan_id}/sample", data={"token": token})
    assert after.status_code == 409
    store.shutdown()


def test_timeout_validation_and_unknown_service(web):
    client, store = web
    bad = client.post(
        "/plans/start",
        data={"service": SMALL, "generic_timeout": "0", "custom_timeout": "5"},
    )
    assert bad.status_code == 400
    too_long = client.post(
        "/plans/start",
        data={"service": SMALL, "generic_timeout": "1000", "custom_timeout": "5"},
    )
    assert too_long.status_code == 400
    unknown = client.post(
        "/plans/start",
        data={"service": "no-such-service", "generic_timeout": "5", "custom_timeout": "5"},
    )
    assert unknown.status_code == 400
    store.shutdown()


def test_large_and_small_services_differ_in_rows_and_buffers(web):
    client, store = web
    big = _plan(client, _start(client, LARGE, generic=60, custom=60))
    small = _plan(client, _start(client, SMALL, generic=60, custom=60))
    assert big["generic"]["returned_rows"] > small["generic"]["returned_rows"] * 100
    assert big["generic"]["shared_hit_blocks"] > small["generic"]["shared_hit_blocks"]
    store.shutdown()
