"""Prepared-statement plan diagnosis.

One round keeps a *single* real PostgreSQL session running one transaction:

* the transaction is ``REPEATABLE READ, READ ONLY`` and its snapshot is fixed
  by the first query, so every measurement in the round reads exactly the same
  snapshot;
* a fixed statement (``plan_diag_lookup``) is prepared once.  The same
  statement is executed twice — first forced to a generic plan, then forced to
  a custom plan — against the same parameter (the chosen service);
* each execution is measured with ``EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)``
  under its own ``statement_timeout``, inside its own savepoint.  A timed-out
  path is recorded as such and rolled back to its savepoint; the other path
  still runs on the untouched snapshot;
* a sample deployment can be committed from the page between the two runs.
  It is committed by a *separate* session, so it becomes visible to new
  snapshots immediately (and the page shows the count after committing) while
  staying invisible to this round's frozen snapshot;
* the round's session is released on completion, cancellation, restart and
  shutdown.  A committed sample deployment is ordinary table data and is kept.
"""

from __future__ import annotations

import datetime as dt
import hmac
import logging
import secrets
import threading
import time
import uuid
from collections import OrderedDict
from typing import Any

import psycopg
from psycopg import sql

from .config import MAX_PLAN_TIMEOUT_SECONDS, settings
from .db import DEPLOYMENT_TABLE, connect, insert_sample_deployment, plan_service_catalog

logger = logging.getLogger("lockdrill.plans")

PLAN_QUERY = (
    "SELECT id, service_name, version, environment, status, deployed_at\n"
    f"FROM {DEPLOYMENT_TABLE}\n"
    "WHERE service_name = $1\n"
    "ORDER BY deployed_at DESC"
)

PREPARED_NAME = "plan_diag_lookup"

PATH_MODES = {"generic": "force_generic_plan", "custom": "force_custom_plan"}
PATH_LABELS = {"generic": "通用计划", "custom": "自定义计划"}

TERMINAL_STATES = {"completed", "cancelled", "error"}
APP_ROLE = "plans"


class PlanError(Exception):
    status_code = 400


class PlanNotFound(PlanError):
    status_code = 410


class PlanTokenMismatch(PlanError):
    status_code = 403


class PlanStateError(PlanError):
    status_code = 409


def utcnow() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def iso(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, dt.datetime):
        return value.isoformat(sep=" ", timespec="microseconds")
    return str(value)


def _app_name(round_id: str) -> str:
    # The "plans:" segment lets startup cleanup find sessions left behind by a
    # previous process without touching drill/admin/health connections.
    return f"{settings.session_prefix}:{APP_ROLE}:round:{round_id}"[:63]


def clamp_timeout(value: Any, label: str) -> float:
    try:
        seconds = float(value)
    except (TypeError, ValueError) as exc:
        raise PlanError(f"{label}超时必须是数字（秒）。") from exc
    if not seconds > 0:
        raise PlanError(f"{label}超时必须大于 0 秒。")
    if seconds > MAX_PLAN_TIMEOUT_SECONDS:
        raise PlanError(
            f"{label}超时不能超过 {MAX_PLAN_TIMEOUT_SECONDS:g} 秒"
            "（本轮会占用一个数据库会话）。"
        )
    return round(seconds, 3)


class PlanRound:
    """One diagnosis round and its single PostgreSQL session."""

    def __init__(
        self,
        round_id: str,
        round_no: int,
        token: str,
        service: str,
        generic_timeout: float,
        custom_timeout: float,
    ) -> None:
        self.id = round_id
        self.round = round_no
        self.token = token
        self.service = service
        self.generic_timeout = generic_timeout
        self.custom_timeout = custom_timeout
        self.created_at = utcnow()
        self.status = "starting"
        self.ended_at: dt.datetime | None = None
        self.ended_reason: str | None = None
        self.error: str | None = None

        self.app_name = _app_name(round_id)
        self.conn: psycopg.Connection[Any] | None = None
        self.session_pid: int | None = None
        self.session_backend_start: dt.datetime | None = None
        self.released_at: dt.datetime | None = None
        self.release_reason: str | None = None
        self.release_verified = False

        self.snapshot_id: str | None = None
        self.snapshot_total: int | None = None
        self.snapshot_service: int | None = None

        self.generic: dict[str, Any] | None = None
        self.custom: dict[str, Any] | None = None
        self.sample: dict[str, Any] | None = None

        self.cancel_requested = False
        self.lock = threading.RLock()
        # Held while a path actually executes.  Control operations either take
        # it (nothing running) or interrupt the server session instead.
        self.run_lock = threading.Lock()

    @property
    def is_active(self) -> bool:
        return self.status not in TERMINAL_STATES

    def age_seconds(self) -> float:
        return (utcnow() - self.created_at).total_seconds()


class PlanStore:
    """Process-local registry of diagnosis rounds.

    The deployment runs a single application process, so the registry is
    process-local; PostgreSQL is the source of truth for the session state.
    """

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._start_lock = threading.Lock()
        self._rounds: "OrderedDict[str, PlanRound]" = OrderedDict()
        self._active_id: str | None = None
        self._round = 0
        self._stopping = False

    # -- registry --------------------------------------------------------
    def get(self, round_id: str) -> PlanRound | None:
        with self._lock:
            return self._rounds.get(round_id)

    def require(self, round_id: str) -> PlanRound:
        found = self.get(round_id)
        if found is None:
            raise PlanNotFound(
                "该计划诊断记录已不存在（服务可能已重启或记录已清理），未执行任何操作。"
            )
        return found

    def active(self) -> PlanRound | None:
        with self._lock:
            if self._active_id is None:
                return None
            return self._rounds.get(self._active_id)

    def recent(self, limit: int = 8) -> list[PlanRound]:
        with self._lock:
            items = list(self._rounds.values())
        return items[-limit:][::-1]

    def _register(self, round_: PlanRound) -> None:
        with self._lock:
            while len(self._rounds) >= 20:
                removable = next(
                    (rid for rid, item in self._rounds.items() if not item.is_active),
                    None,
                )
                if removable is None:
                    break
                self._rounds.pop(removable, None)
            self._rounds[round_.id] = round_
            self._active_id = round_.id

    def _set_active(self, round_id: str | None) -> None:
        with self._lock:
            self._active_id = round_id

    # -- start / run -----------------------------------------------------
    def start(
        self, service: str, generic_timeout: Any, custom_timeout: Any
    ) -> PlanRound:
        generic_timeout = clamp_timeout(generic_timeout, "通用计划")
        custom_timeout = clamp_timeout(custom_timeout, "自定义计划")
        service = (service or "").strip()
        if not service:
            raise PlanError("请选择一个服务。")
        if service not in {item["name"] for item in plan_service_catalog()}:
            raise PlanError(f"服务 {service!r} 不在样例表中，请刷新页面后重试。")

        with self._start_lock:
            if self._stopping:
                raise PlanError("服务正在关闭，无法开始新的计划诊断。")
            self.cleanup_expired()
            previous = self.active()
            if previous is not None and previous.is_active:
                self._terminate(previous, "开始新一轮计划诊断，上一轮已被结束")
            with self._lock:
                self._round += 1
                round_no = self._round
            round_ = PlanRound(
                uuid.uuid4().hex,
                round_no,
                secrets.token_urlsafe(24),
                service,
                generic_timeout,
                custom_timeout,
            )
            self._register(round_)
            try:
                self._open_session(round_)
            except Exception as exc:
                message = f"{type(exc).__name__}: {exc}"
                self._discard_session(round_)
                with round_.lock:
                    round_.status = "error"
                    round_.error = f"计划诊断初始化失败：{message}"
                    round_.ended_reason = round_.error
                    round_.ended_at = utcnow()
                self._set_active(None)
                raise PlanError(f"无法开始计划诊断：{message}") from exc

            # The generic plan is the first real measurement and runs right
            # away; the custom plan waits for the user's "continue".
            with round_.lock:
                round_.status = "running_generic"
            result = self._run_path(round_, "generic")
            with round_.lock:
                if round_.status == "running_generic":
                    if result["status"] == "error":
                        round_.status = "error"
                        round_.ended_reason = "通用计划执行出错，数据库会话已释放"
                        round_.ended_at = utcnow()
                    else:
                        round_.status = "awaiting_continue"
            if round_.status == "error":
                self._release_session(round_, "通用计划执行出错，数据库会话已释放")
            elif round_.cancel_requested:
                # Cancelled from another thread while the generic run was in
                # flight: that caller could not release the session, so do it.
                self._close_local_session(round_, "本轮已取消")
                if self._active_id == round_.id:
                    self._set_active(None)
            return round_

    def _open_session(self, round_: PlanRound) -> None:
        conn = connect(autocommit=False, application_name=round_.app_name)
        try:
            # Both settings must precede the first query: the snapshot is fixed
            # by that query and then never changes for this round.
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            identity = conn.execute(
                """
                SELECT pg_backend_pid() AS pid, backend_start,
                       pg_current_snapshot()::text AS snapshot
                FROM pg_stat_activity
                WHERE pid = pg_backend_pid()
                """
            ).fetchone()
            baseline = conn.execute(
                f"""
                SELECT count(*) AS total,
                       count(*) FILTER (WHERE service_name = %s) AS svc
                FROM {DEPLOYMENT_TABLE}
                """,
                (round_.service,),
            ).fetchone()
            conn.execute(f"PREPARE {PREPARED_NAME}(text) AS {PLAN_QUERY}")
        except BaseException:
            try:
                conn.close()
            except Exception:
                pass
            raise
        with round_.lock:
            round_.conn = conn
            round_.session_pid = identity["pid"]
            round_.session_backend_start = identity["backend_start"]
            round_.snapshot_id = identity["snapshot"]
            round_.snapshot_total = baseline["total"]
            round_.snapshot_service = baseline["svc"]

    def _run_path(self, round_: PlanRound, kind: str) -> dict[str, Any]:
        """Execute one plan path on the round's frozen snapshot.

        A timeout rolls back to this path's savepoint only, leaving the round
        transaction and its snapshot intact for the other path.
        """
        timeout = round_.generic_timeout if kind == "generic" else round_.custom_timeout
        mode = PATH_MODES[kind]
        timeout_ms = max(1, int(round(timeout * 1000)))

        result: dict[str, Any] = {
            "path": kind,
            "label": PATH_LABELS[kind],
            "status": "error",
            "timeout_seconds": timeout,
            "plan_mode": "generic" if kind == "generic" else "custom",
            "plan_mode_verified": False,
            "plan_counters_before": None,
            "plan_counters_after": None,
            "snapshot_id": None,
            "snapshot_unchanged": False,
            "returned_rows": None,
            "snapshot_service_records": round_.snapshot_service,
            "snapshot_rows_match": False,
            "shared_hit_blocks": None,
            "shared_read_blocks": None,
            "execution_ms": None,
            "planning_ms": None,
            "wall_ms": None,
            "node_type": None,
            "plan_rows": None,
            "plan_text": None,
            "plan_json": None,
            "error": None,
            "started_at": None,
            "finished_at": None,
        }

        with round_.lock:
            cancelled = round_.cancel_requested
            conn = round_.conn
        if cancelled:
            result["status"] = "cancelled"
            result["error"] = "本轮已被取消，未执行该计划。"
            return self._record_path(round_, kind, result)
        if conn is None or conn.closed:
            result["error"] = "本轮数据库会话已释放，无法执行该计划。"
            return self._record_path(round_, kind, result)

        result["started_at"] = iso(utcnow())
        try:
            with round_.run_lock:
                with round_.lock:
                    cancelled = round_.cancel_requested
                    conn = round_.conn
                if cancelled:
                    result["status"] = "cancelled"
                    result["error"] = "本轮已被取消，未执行该计划。"
                    return self._record_path(round_, kind, result)
                if conn is None or conn.closed:
                    result["error"] = "本轮数据库会话已释放，无法执行该计划。"
                    return self._record_path(round_, kind, result)

                snapshot_before = round_.snapshot_id
                conn.execute("SAVEPOINT plan_path")
                try:
                    # set_config(..., true) is local to the transaction; the
                    # savepoint rollback below also undoes it.
                    conn.execute(
                        "SELECT set_config('statement_timeout', %s, true)",
                        (f"{timeout_ms}ms",),
                    )
                    conn.execute(
                        "SELECT set_config('plan_cache_mode', %s, true)", (mode,)
                    )
                    before = _prepared_counters(conn)
                    result["plan_counters_before"] = before
                    started = time.monotonic()
                    doc = conn.execute(
                        sql.SQL(
                            "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "
                            f"EXECUTE {PREPARED_NAME}({{}})"
                        ).format(sql.Literal(round_.service))
                    ).fetchone()["QUERY PLAN"][0]
                    elapsed_ms = (time.monotonic() - started) * 1000.0
                    after = _prepared_counters(conn)
                    result["plan_counters_after"] = after

                    plan = doc.get("Plan") or {}
                    returned = _as_number(plan.get("Actual Rows"))
                    result.update(
                        {
                            "status": "ok",
                            "returned_rows": returned,
                            "shared_hit_blocks": plan.get("Shared Hit Blocks"),
                            "shared_read_blocks": plan.get("Shared Read Blocks"),
                            "execution_ms": _as_number(doc.get("Execution Time")),
                            "planning_ms": _as_number(doc.get("Planning Time")),
                            "wall_ms": round(elapsed_ms, 3),
                            "node_type": plan.get("Node Type"),
                            "plan_rows": _as_number(plan.get("Plan Rows")),
                            "plan_text": _render_plan(doc),
                            "plan_json": doc,
                            "snapshot_rows_match": (
                                round_.snapshot_service is not None
                                and returned == round_.snapshot_service
                            ),
                        }
                    )
                    result["plan_mode_verified"] = _mode_was_used(kind, before, after)
                except psycopg.errors.QueryCanceled as exc:
                    result["status"] = "timeout"
                    result["error"] = (
                        f"超过 {timeout:g} 秒未完成，PostgreSQL 在服务端取消了该语句；"
                        "本路标记为超时。"
                    )
                    result["sqlstate"] = exc.sqlstate
                except psycopg.errors.ReadOnlySqlTransaction as exc:
                    result["status"] = "error"
                    result["error"] = f"只读事务拒绝了该语句：{exc}"
                    result["sqlstate"] = exc.sqlstate
                except psycopg.OperationalError as exc:
                    # Termination by cancel/restart also lands here; the round
                    # state already says why, so keep that status.
                    if round_.cancel_requested:
                        result["status"] = "cancelled"
                        result["error"] = "本轮已被取消，数据库会话已释放。"
                    else:
                        result["status"] = "error"
                        result["error"] = f"数据库会话中断：{exc}"
                except Exception as exc:
                    result["status"] = "error"
                    result["error"] = f"{type(exc).__name__}: {exc}"
                finally:
                    if not conn.closed:
                        try:
                            conn.execute("ROLLBACK TO SAVEPOINT plan_path")
                            conn.execute("RELEASE SAVEPOINT plan_path")
                            result["snapshot_id"] = _current_snapshot(conn)
                            result["snapshot_unchanged"] = (
                                snapshot_before is not None
                                and result["snapshot_id"] == snapshot_before
                            )
                        except Exception:
                            logger.exception(
                                "could not roll back path savepoint for round %s",
                                round_.id,
                            )
                            result["status"] = "error"
                            result["error"] = (
                                (result.get("error") or "")
                                + " 保存点回滚失败，本轮会话状态不可靠。"
                            ).strip()
                            self._abandon_session(round_, "保存点回滚失败，会话已释放")
        except Exception as exc:
            result["status"] = "error"
            result["error"] = f"{type(exc).__name__}: {exc}"
        finally:
            result["finished_at"] = iso(utcnow())
        return self._record_path(round_, kind, result)

    def _record_path(
        self, round_: PlanRound, kind: str, result: dict[str, Any]
    ) -> dict[str, Any]:
        result.setdefault("finished_at", iso(utcnow()))
        with round_.lock:
            if round_.cancel_requested and result["status"] in ("ok", "timeout"):
                result["status"] = "cancelled"
                result["error"] = "本轮已被取消，该路结果不再计入。"
            if kind == "generic":
                round_.generic = result
            else:
                round_.custom = result
            if result["status"] == "error":
                round_.error = result["error"]
        return result

    def continue_round(self, round_id: str, token: str) -> PlanRound:
        round_ = self.require(round_id)
        self._check_token(round_, token)
        with round_.lock:
            if round_.status == "awaiting_continue":
                round_.status = "running_custom"
            elif round_.status == "running_custom":
                raise PlanStateError("自定义计划正在执行，请等待本次测量完成。")
            elif round_.status == "completed":
                raise PlanStateError("本轮两路测量都已完成，不会再执行任何语句。")
            elif round_.status == "cancelled":
                raise PlanStateError("本轮已取消，数据库会话已释放。")
            elif round_.status == "error":
                raise PlanStateError(
                    f"本轮已因错误结束（{round_.error or '未知原因'}），不再执行任何语句。"
                )
            else:
                raise PlanStateError(f"当前状态为 {round_.status}，不能继续执行。")

        result = self._run_path(round_, "custom")
        with round_.lock:
            if round_.status == "running_custom":
                if result["status"] == "error":
                    round_.status = "error"
                    round_.ended_reason = "自定义计划执行出错，数据库会话已释放"
                else:
                    round_.status = "completed"
                    round_.ended_reason = round_.ended_reason or "两路测量均已完成"
                round_.ended_at = utcnow()
            cancelled = round_.cancel_requested
        # The round's session is no longer needed: release it now instead of
        # leaving a session (and its snapshot) behind.
        reason = "本轮已取消" if cancelled else "本轮测量结束，数据库会话已释放"
        self._release_session(round_, reason)
        return round_

    # -- sample deployment ----------------------------------------------
    def submit_sample(self, round_id: str, token: str) -> PlanRound:
        round_ = self.require(round_id)
        self._check_token(round_, token)
        with round_.lock:
            if round_.sample is not None:
                raise PlanStateError("本轮已经提交过一条样例部署，不会重复提交。")
            if round_.status != "awaiting_continue":
                raise PlanStateError(
                    "样例部署只能在两路测量之间（通用计划已结束、自定义计划未开始）提交；"
                    f"当前状态为 {round_.status}。"
                )
        version = f"sample-{round_.id[:8]}"
        try:
            info = insert_sample_deployment(
                round_.service,
                version,
                f"plan diagnosis round #{round_.round} sample",
            )
        except Exception as exc:
            raise PlanError(f"样例部署提交失败：{type(exc).__name__}: {exc}") from exc
        with round_.lock:
            if round_.sample is not None:
                raise PlanStateError("本轮已经提交过一条样例部署，不会重复提交。")
            round_.sample = {
                "id": info["id"],
                "version": info["version"],
                "deployed_at": iso(info["deployed_at"]),
                "count_after": info["count_after"],
                "snapshot_service_records": round_.snapshot_service,
                "in_round_snapshot": False,
                "submitted_at": iso(utcnow()),
            }
        return round_

    # -- cancel / cleanup ------------------------------------------------
    def cancel(
        self, round_id: str, token: str, reason: str = "用户取消了本轮计划诊断"
    ) -> PlanRound:
        round_ = self.require(round_id)
        self._check_token(round_, token)
        with round_.lock:
            if round_.status in TERMINAL_STATES:
                return round_  # idempotent: nothing left to release
            round_.cancel_requested = True
            round_.ended_reason = reason
            round_.ended_at = utcnow()

        if round_.run_lock.acquire(blocking=False):
            # Nothing is executing: release the session directly.
            try:
                with round_.lock:
                    if round_.status not in TERMINAL_STATES:
                        round_.status = "cancelled"
                self._close_local_session(round_, reason)
            finally:
                round_.run_lock.release()
            return round_

        # A path is still executing and its thread owns the session.  Stop the
        # statement server-side, let that thread unwind, then release.
        self._terminate_backend(round_)
        if round_.run_lock.acquire(timeout=_cancel_wait_seconds()):
            round_.run_lock.release()
        else:
            logger.warning("round %s did not stop promptly after cancellation", round_.id)
        with round_.lock:
            if round_.status not in TERMINAL_STATES:
                round_.status = "cancelled"
        self._close_local_session(round_, reason)
        return round_

    def _terminate(self, round_: PlanRound, reason: str) -> None:
        """End a round without requiring its token (start / shutdown / TTL)."""
        with round_.lock:
            round_.cancel_requested = True
            round_.ended_reason = reason
            round_.ended_at = utcnow()
            if round_.status not in TERMINAL_STATES:
                round_.status = "cancelled"
        self._terminate_backend(round_)
        if not round_.run_lock.acquire(timeout=_cancel_wait_seconds()):
            logger.warning("round %s still running while ending it", round_.id)
        else:
            round_.run_lock.release()
        self._close_local_session(round_, reason)
        if self._active_id == round_.id:
            self._set_active(None)

    def _terminate_backend(self, round_: PlanRound) -> None:
        pid = round_.session_pid
        started = round_.session_backend_start
        if pid is None or started is None:
            return
        try:
            with _admin() as admin:
                row = admin.execute(
                    """
                    SELECT pid, pg_terminate_backend(pid) AS terminated
                    FROM pg_stat_activity
                    WHERE pid = %s
                      AND backend_start = %s
                      AND application_name = %s
                    """,
                    (pid, started, round_.app_name),
                ).fetchone()
                if row is not None:
                    logger.info("terminated plan session %s for round %s", pid, round_.id)
        except Exception:
            logger.exception("could not terminate plan session for round %s", round_.id)

    def _close_local_session(self, round_: PlanRound, reason: str) -> None:
        with round_.lock:
            conn = round_.conn
            round_.conn = None
        if conn is not None:
            try:
                if not conn.closed:
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                    conn.close()
            except Exception:
                logger.exception("could not close plan session for round %s", round_.id)
        with round_.lock:
            if round_.released_at is None:
                round_.released_at = utcnow()
                round_.release_reason = reason
        round_.release_verified = self._session_gone(round_)

    def _release_session(self, round_: PlanRound, reason: str) -> None:
        """Release the round's session after its last measurement."""
        self._close_local_session(round_, reason)

    def _abandon_session(self, round_: PlanRound, reason: str) -> None:
        self._terminate_backend(round_)
        self._close_local_session(round_, reason)

    def _discard_session(self, round_: PlanRound) -> None:
        with round_.lock:
            conn = round_.conn
            round_.conn = None
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        with round_.lock:
            if round_.released_at is None:
                round_.released_at = utcnow()
                round_.release_reason = "计划诊断初始化失败"
        round_.release_verified = self._session_gone(round_)

    def _session_gone(self, round_: PlanRound) -> bool:
        """True when PostgreSQL no longer has this round's exact session."""
        pid = round_.session_pid
        if pid is None:
            return True
        try:
            with _admin() as admin:
                row = admin.execute(
                    """
                    SELECT 1 FROM pg_stat_activity
                    WHERE pid = %s AND backend_start = %s AND application_name = %s
                    """,
                    (pid, round_.session_backend_start, round_.app_name),
                ).fetchone()
                return row is None
        except Exception:
            logger.exception("could not verify plan session release for %s", round_.id)
            return False

    def cleanup_expired(self) -> None:
        with self._lock:
            rounds = list(self._rounds.values())
        for round_ in rounds:
            if round_.is_active and round_.age_seconds() > settings.plan_ttl_seconds:
                self._terminate(round_, "计划诊断超过保留时长，已自动结束并释放会话")

    def shutdown(self) -> None:
        with self._start_lock:
            self._stopping = True
        with self._lock:
            rounds = list(self._rounds.values())
        for round_ in rounds:
            if round_.is_active:
                self._terminate(round_, "服务关闭，计划诊断会话已释放")

    def reset(self, reason: str = "应用重启，计划诊断记录已丢弃") -> None:
        with self._lock:
            rounds = list(self._rounds.values())
        for round_ in rounds:
            self._terminate(round_, reason)
        with self._lock:
            self._rounds.clear()
            self._active_id = None
            self._round = 0

    def _check_token(self, round_: PlanRound, token: str | None) -> None:
        if token is None or not hmac.compare_digest(token, round_.token):
            raise PlanTokenMismatch(
                "页面令牌不匹配（可能来自已结束的旧页面），未执行任何操作。"
            )

    # -- observation -----------------------------------------------------
    def snapshot(self, round_: PlanRound) -> dict[str, Any]:
        with round_.lock:
            snap: dict[str, Any] = {
                "id": round_.id,
                "round": round_.round,
                "service": round_.service,
                "status": round_.status,
                "created_at": iso(round_.created_at),
                "ended_at": iso(round_.ended_at),
                "ended_reason": round_.ended_reason,
                "error": round_.error,
                "is_active": round_.is_active,
                "generic_timeout": round_.generic_timeout,
                "custom_timeout": round_.custom_timeout,
                "snapshot": {
                    "id": round_.snapshot_id,
                    "total_records": round_.snapshot_total,
                    "service_records": round_.snapshot_service,
                },
                "session": {
                    "pid": round_.session_pid,
                    "backend_start": iso(round_.session_backend_start),
                    "application_name": round_.app_name,
                    "released_at": iso(round_.released_at),
                    "release_reason": round_.release_reason,
                    "release_verified": round_.release_verified,
                    "alive": False,
                    "state": None,
                    "xact_start": None,
                    "query": None,
                    "wait_event_type": None,
                    "wait_event": None,
                    "snapshot_id": round_.snapshot_id,
                },
                "generic": round_.generic,
                "custom": round_.custom,
                "sample": round_.sample,
                "query": PLAN_QUERY,
                "prepared_name": PREPARED_NAME,
                "can_continue": round_.status == "awaiting_continue",
                "can_sample": (
                    round_.status == "awaiting_continue" and round_.sample is None
                ),
                "can_cancel": round_.is_active,
            }
            session_pid = round_.session_pid
            backend_start = round_.session_backend_start
            app_name = round_.app_name
            released = round_.released_at is not None

        if session_pid is not None and not released:
            try:
                with _admin() as admin:
                    row = admin.execute(
                        """
                        SELECT pid, backend_start, state, xact_start, query,
                               wait_event_type, wait_event, application_name
                        FROM pg_stat_activity
                        WHERE pid = %s
                        """,
                        (session_pid,),
                    ).fetchone()
                if (
                    row is not None
                    and row["backend_start"] == backend_start
                    and row["application_name"] == app_name
                ):
                    snap["session"].update(
                        {
                            "alive": True,
                            "state": row["state"],
                            "xact_start": iso(row["xact_start"]),
                            "query": row["query"],
                            "wait_event_type": row["wait_event_type"],
                            "wait_event": row["wait_event"],
                        }
                    )
            except Exception as exc:
                snap["db_error"] = f"{type(exc).__name__}: {exc}"
        return snap


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _admin() -> psycopg.Connection[Any]:
    return connect(
        application_name=f"{settings.session_prefix}:plans-admin", autocommit=True
    )


def _prepared_counters(conn: psycopg.Connection[Any]) -> dict[str, int] | None:
    row = conn.execute(
        """
        SELECT generic_plans, custom_plans
        FROM pg_prepared_statements
        WHERE name = %s
        """,
        (PREPARED_NAME,),
    ).fetchone()
    if row is None:
        return None
    return {"generic": int(row["generic_plans"]), "custom": int(row["custom_plans"])}


def _mode_was_used(
    kind: str, before: dict[str, int] | None, after: dict[str, int] | None
) -> bool:
    """Prove from PostgreSQL's counters that this path used the forced mode."""
    if before is None or after is None:
        return False
    return after.get(kind, 0) - before.get(kind, 0) >= 1


def _current_snapshot(conn: psycopg.Connection[Any]) -> str | None:
    try:
        return conn.execute(
            "SELECT pg_current_snapshot()::text AS snap"
        ).fetchone()["snap"]
    except Exception:
        return None


def _as_number(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return value


def _render_plan(doc: dict[str, Any]) -> str:
    """Render the JSON plan as a readable indented tree."""
    lines: list[str] = []

    def walk(node: dict[str, Any], depth: int) -> None:
        indent = "  " * depth
        parts = [f"{indent}{node.get('Node Type', '?')}"]
        if node.get("Relation Name"):
            parts.append(f"on {node['Relation Name']}")
        if node.get("Index Name"):
            parts.append(f"using {node['Index Name']}")
        if node.get("Total Cost") is not None:
            parts.append(
                f"(cost={node['Total Cost']:g} rows={node.get('Plan Rows')})"
            )
        if node.get("Actual Rows") is not None:
            actual = f"actual rows={node['Actual Rows']}"
            loops = node.get("Actual Loops", 1)
            if loops and loops > 1:
                actual += f" loops={loops}"
            actual += f" time={node.get('Actual Total Time')}ms"
            parts.append(actual)
        parts.append(
            f"shared hit={node.get('Shared Hit Blocks', 0)} "
            f"read={node.get('Shared Read Blocks', 0)}"
        )
        lines.append(" ".join(parts))
        for extra in (
            "Index Cond",
            "Filter",
            "Sort Key",
            "Join Type",
            "Hash Cond",
            "Merge Cond",
        ):
            if extra in node:
                value = node[extra]
                if isinstance(value, list):
                    value = ", ".join(str(item) for item in value)
                lines.append(f"{indent}  {extra}: {value}")
        for child in node.get("Plans") or []:
            walk(child, depth + 1)

    walk(doc.get("Plan") or {}, 0)
    if "Execution Time" in doc:
        lines.append(f"Execution Time: {doc['Execution Time']} ms")
    if "Planning Time" in doc:
        lines.append(f"Planning Time: {doc['Planning Time']} ms")
    return "\n".join(lines)


def _cancel_wait_seconds() -> float:
    return max(5.0, float(settings.connect_timeout) + 3.0)


# ---------------------------------------------------------------------------
# Module-level store instance
# ---------------------------------------------------------------------------

store = PlanStore()
