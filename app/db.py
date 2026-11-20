"""Database helpers."""

from __future__ import annotations

from typing import Any

import psycopg
from psycopg.rows import dict_row

from .config import settings

DRILL_ROW_ID = 1

# Sample table used by the prepared-statement plan diagnosis.  It deliberately
# contains services with very different numbers of deployment records, so the
# same prepared query has a different cost depending on the parameter value.
DEPLOYMENT_TABLE = "deployment"

# (service name, number of seed rows, number of distinct versions)
PLAN_SERVICES = (
    ("checkout-hub", 120_000, 40),
    ("billing-api", 3_000, 17),
    ("edge-auth", 24, 5),
)

# Advisory lock serialising the one-time seed when several processes start
# against the same database.
_SEED_ADVISORY_LOCK = 0x504C4449


def connect(
    *,
    application_name: str | None = None,
    autocommit: bool = False,
) -> psycopg.Connection[Any]:
    """Open a connection with the drill's standard connection settings.

    Rows are returned as dicts so callers can address columns by name.
    """
    kwargs: dict[str, Any] = {
        "connect_timeout": settings.connect_timeout,
        "autocommit": autocommit,
        "row_factory": dict_row,
    }
    if application_name is not None:
        kwargs["application_name"] = application_name
    return psycopg.connect(settings.database_url, **kwargs)


def ensure_schema() -> None:
    """Create and seed the tables used by the app.

    * ``lock_drill_row`` — single row used by the row-lock drill;
    * ``deployment`` — sample deployment history, seeded once with services of
      very different sizes for the prepared-plan diagnosis.
    """
    with connect(application_name=f"{settings.session_prefix}:setup") as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS lock_drill_row (
                id integer PRIMARY KEY,
                value integer NOT NULL,
                updated_at timestamptz NOT NULL DEFAULT now()
            )
            """
        )
        conn.execute(
            """
            INSERT INTO lock_drill_row (id, value)
            VALUES (%s, 0)
            ON CONFLICT (id) DO NOTHING
            """,
            (DRILL_ROW_ID,),
        )
        _ensure_deployment_schema(conn)
        conn.commit()


def _ensure_deployment_schema(conn: psycopg.Connection[Any]) -> None:
    conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {DEPLOYMENT_TABLE} (
            id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            service_name text NOT NULL,
            version text NOT NULL,
            environment text NOT NULL,
            status text NOT NULL,
            deployed_at timestamptz NOT NULL,
            detail text NOT NULL DEFAULT '',
            is_sample boolean NOT NULL DEFAULT false
        )
        """
    )
    conn.execute(
        f"""
        CREATE INDEX IF NOT EXISTS deployment_service_name_idx
        ON {DEPLOYMENT_TABLE} (service_name)
        """
    )
    conn.execute(
        f"""
        CREATE INDEX IF NOT EXISTS deployment_service_deployed_at_idx
        ON {DEPLOYMENT_TABLE} (service_name, deployed_at DESC)
        """
    )

    # Only one startup seeds: hold a transaction-scoped advisory lock while
    # checking and inserting, so concurrent app processes cannot double-seed.
    conn.execute("SELECT pg_advisory_xact_lock(%s)", (_SEED_ADVISORY_LOCK,))
    existing = conn.execute(
        f"SELECT count(*) AS n FROM {DEPLOYMENT_TABLE}"
    ).fetchone()["n"]
    if existing:
        return

    for service, rows, versions in PLAN_SERVICES:
        conn.execute(
            f"""
            INSERT INTO {DEPLOYMENT_TABLE}
                (service_name, version, environment, status, deployed_at, detail, is_sample)
            SELECT
                %(service)s,
                'v0.' || mod(g, %(versions)s)::text,
                CASE WHEN mod(g, 3) = 0 THEN 'prod' ELSE 'staging' END,
                CASE WHEN mod(g, 7) = 0 THEN 'rolled_back' ELSE 'succeeded' END,
                now() - make_interval(mins => g),
                'seed-' || g::text,
                false
            FROM generate_series(1, %(rows)s) AS g
            """,
            {"service": service, "rows": rows, "versions": versions},
        )
    conn.execute(f"ANALYZE {DEPLOYMENT_TABLE}")


def plan_service_catalog() -> list[dict[str, Any]]:
    """Return services in the sample table with their current record counts."""
    with connect(
        application_name=f"{settings.session_prefix}:catalog", autocommit=True
    ) as conn:
        rows = conn.execute(
            f"""
            SELECT service_name, count(*) AS records
            FROM {DEPLOYMENT_TABLE}
            GROUP BY service_name
            ORDER BY records DESC, service_name
            """
        ).fetchall()
    return [{"name": row["service_name"], "records": row["records"]} for row in rows]


def insert_sample_deployment(service: str, version: str, detail: str) -> dict[str, Any]:
    """Commit one sample deployment in its own session and return its count.

    A separate autocommit connection is essential: the committed row must be
    visible to *new* database snapshots while remaining invisible to the
    diagnosis round's already-open repeatable-read snapshot.
    """
    with connect(
        application_name=f"{settings.session_prefix}:plansample", autocommit=True
    ) as conn:
        row = conn.execute(
            f"""
            INSERT INTO {DEPLOYMENT_TABLE}
                (service_name, version, environment, status, deployed_at, detail, is_sample)
            VALUES (%s, %s, 'prod', 'submitted', now(), %s, true)
            RETURNING id, deployed_at
            """,
            (service, version, detail),
        ).fetchone()
        count = conn.execute(
            f"SELECT count(*) AS n FROM {DEPLOYMENT_TABLE} WHERE service_name = %s",
            (service,),
        ).fetchone()["n"]
    return {
        "id": row["id"],
        "version": version,
        "deployed_at": row["deployed_at"],
        "count_after": count,
    }
