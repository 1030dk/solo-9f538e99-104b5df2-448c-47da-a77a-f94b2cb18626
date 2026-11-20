"""FastAPI application for the PostgreSQL drills.

Two drills share one page and one database:

* the row-lock drill (``app.drill``) — find the real row-lock holder and
  release only that session;
* the prepared-plan diagnosis (``app.plans``) — measure the generic and custom
  plans of the same prepared query on one frozen snapshot.
"""

from __future__ import annotations

import logging
import os
import time
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, Form, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from .config import settings
from .db import connect, ensure_schema, plan_service_catalog
from .drill import DrillError, store
from .plans import PlanError, store as plan_store

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("lockdrill.web")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
templates = Jinja2Templates(directory=os.path.join(BASE_DIR, "templates"))


@asynccontextmanager
async def lifespan(_app: FastAPI):
    for attempt in range(1, 31):
        try:
            ensure_schema()
            logger.info("drill schema ready")
            break
        except Exception as exc:  # database may still be starting
            logger.warning("database not ready (attempt %s): %s", attempt, exc)
            if attempt == 30:
                raise
            time.sleep(1)
    # Any session naming this app instance is a leftover from a previous
    # process (a restart loses the in-memory registries): end it and start
    # clean.  Committed data (including sample deployments) is untouched.
    try:
        with connect(application_name="lockdrill:startup", autocommit=True) as conn:
            rows = conn.execute(
                """
                SELECT pid FROM pg_stat_activity
                WHERE application_name LIKE %s
                  AND pid <> pg_backend_pid()
                """,
                (f"{settings.session_prefix}:%",),
            ).fetchall()
            for row in rows:
                conn.execute("SELECT pg_terminate_backend(%s)", (row["pid"],))
            if rows:
                logger.info("terminated %s orphaned drill session(s)", len(rows))
    except Exception:
        logger.exception("could not clean up orphaned drill sessions")
    try:
        yield
    finally:
        logger.info("shutting down: releasing drill sessions")
        store.shutdown()
        plan_store.shutdown()


app = FastAPI(title="PostgreSQL 演练台", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=os.path.join(BASE_DIR, "static")), name="static")


def _json_error(exc: DrillError | PlanError) -> JSONResponse:
    return JSONResponse(
        {"ok": False, "error": str(exc), "kind": type(exc).__name__},
        status_code=getattr(exc, "status_code", 400),
    )


def _resolve(drill_id: str | None):
    if drill_id is None:
        return store.active()
    return store.get(drill_id)


def _plan_services() -> list[dict[str, Any]]:
    try:
        return plan_service_catalog()
    except Exception:
        logger.exception("could not read the deployment service catalog")
        return []


def _render(
    request: Request,
    *,
    drill_id: str | None = None,
    plan_id: str | None = None,
    message: str | None = None,
    error: str | None = None,
    status_code: int = 200,
) -> HTMLResponse:
    drill = _resolve(drill_id)
    snapshot = store.snapshot(drill) if drill is not None else None
    if plan_id is None:
        plan_round = plan_store.active()
    else:
        plan_round = plan_store.get(plan_id)
    plan_snapshot = (
        plan_store.snapshot(plan_round) if plan_round is not None else None
    )
    context: dict[str, Any] = {
        "request": request,
        "snapshot": snapshot,
        "plan": plan_snapshot,
        # Each page token is bound to its own round; old pages carry old
        # tokens and are rejected by the server.
        "token": drill.token if drill is not None else None,
        "plan_token": plan_round.token if plan_round is not None else None,
        "services": _plan_services(),
        "default_plan_timeout": settings.plan_default_timeout_seconds,
        "recent": [store.snapshot(item) for item in store.recent()],
        "recent_plans": [plan_store.snapshot(item) for item in plan_store.recent()],
        "message": message,
        "error": error,
    }
    return templates.TemplateResponse(request, "index.html", context, status_code=status_code)


@app.get("/", response_class=HTMLResponse)
def index(request: Request) -> HTMLResponse:
    return _render(request)


@app.get("/drill/{drill_id}", response_class=HTMLResponse)
def drill_page(request: Request, drill_id: str) -> HTMLResponse:
    if store.get(drill_id) is None:
        return _render(
            request,
            error="该演练记录已不存在（服务可能已重启或记录已清理），页面不再可操作。",
            status_code=410,
        )
    return _render(request, drill_id=drill_id)


@app.post("/drill/start")
def start_drill(request: Request) -> HTMLResponse:
    try:
        drill = store.start()
    except DrillError as exc:
        return _render(request, error=f"未能开始演练：{exc}", status_code=409)
    return RedirectResponse(url=f"/drill/{drill.id}", status_code=303)


@app.post("/drill/{drill_id}/release", response_class=HTMLResponse)
def release_form(request: Request, drill_id: str, token: str = Form(...)) -> HTMLResponse:
    try:
        store.release(drill_id, token)
    except DrillError as exc:
        return _render(request, drill_id=drill_id, error=str(exc), status_code=exc.status_code)
    return _render(
        request,
        drill_id=drill_id,
        message="解锁操作已完成，下方为以受阻更新真实提交结果作出的判定。",
    )


@app.post("/drill/{drill_id}/end", response_class=HTMLResponse)
def end_form(request: Request, drill_id: str, token: str = Form(...)) -> HTMLResponse:
    try:
        store.end(drill_id, token)
    except DrillError as exc:
        return _render(request, drill_id=drill_id, error=str(exc), status_code=exc.status_code)
    return RedirectResponse(url="/", status_code=303)


# ---------------------------------------------------------------------------
# Prepared-plan diagnosis pages
# ---------------------------------------------------------------------------


@app.get("/plans/{plan_id}", response_class=HTMLResponse)
def plan_page(request: Request, plan_id: str) -> HTMLResponse:
    if plan_store.get(plan_id) is None:
        return _render(
            request,
            error="该计划诊断记录已不存在（服务可能已重启或记录已清理），页面不再可操作。",
            status_code=410,
        )
    return _render(request, plan_id=plan_id)


@app.post("/plans/start")
def start_plan(
    request: Request,
    service: str = Form(...),
    generic_timeout: str = Form(...),
    custom_timeout: str = Form(...),
) -> HTMLResponse:
    try:
        plan_round = plan_store.start(service, generic_timeout, custom_timeout)
    except PlanError as exc:
        return _render(request, error=str(exc), status_code=exc.status_code)
    return RedirectResponse(url=f"/plans/{plan_round.id}", status_code=303)


@app.post("/plans/{plan_id}/continue", response_class=HTMLResponse)
def continue_plan(
    request: Request, plan_id: str, token: str = Form(...)
) -> HTMLResponse:
    try:
        plan_store.continue_round(plan_id, token)
    except PlanError as exc:
        return _render(request, plan_id=plan_id, error=str(exc), status_code=exc.status_code)
    return _render(
        request,
        plan_id=plan_id,
        message="自定义计划已按原快照执行完毕，本轮数据库会话已释放。",
    )


@app.post("/plans/{plan_id}/sample", response_class=HTMLResponse)
def sample_plan_deployment(
    request: Request, plan_id: str, token: str = Form(...)
) -> HTMLResponse:
    try:
        plan_round = plan_store.submit_sample(plan_id, token)
    except PlanError as exc:
        return _render(request, plan_id=plan_id, error=str(exc), status_code=exc.status_code)
    count = plan_round.sample["count_after"] if plan_round.sample else "?"
    return _render(
        request,
        plan_id=plan_id,
        message=(
            f"已提交一条样例部署（{plan_round.service}），提交后记录数 {count}。"
            "本轮快照仍为提交前的状态，该记录将在下一轮进入测量。"
        ),
    )


@app.post("/plans/{plan_id}/cancel", response_class=HTMLResponse)
def cancel_plan(
    request: Request, plan_id: str, token: str = Form(...)
) -> HTMLResponse:
    try:
        plan_store.cancel(plan_id, token)
    except PlanError as exc:
        return _render(request, plan_id=plan_id, error=str(exc), status_code=exc.status_code)
    return _render(
        request,
        plan_id=plan_id,
        message="本轮计划诊断已取消，数据库会话已释放；已提交的样例部署仍在表中。",
    )


# ---------------------------------------------------------------------------
# JSON API (used by the live poller and by automated checks)
# ---------------------------------------------------------------------------


@app.get("/api/state", response_class=JSONResponse)
def api_state(
    drill_id: str | None = None, plan_id: str | None = None
) -> JSONResponse:
    active = store.active()
    drill = store.get(drill_id) if drill_id is not None else active
    active_plan = plan_store.active()
    plan_round = plan_store.get(plan_id) if plan_id is not None else active_plan
    return JSONResponse(
        {
            "ok": True,
            "active_drill_id": active.id if active else None,
            "drill": store.snapshot(drill) if drill is not None else None,
            "active_plan_id": active_plan.id if active_plan else None,
            "plan": plan_store.snapshot(plan_round) if plan_round is not None else None,
            "recent": [store.snapshot(item) for item in store.recent()],
            "recent_plans": [plan_store.snapshot(item) for item in plan_store.recent()],
        }
    )


@app.get("/api/drills/{drill_id}", response_class=JSONResponse)
def api_drill(drill_id: str) -> JSONResponse:
    drill = store.get(drill_id)
    if drill is None:
        return _json_error(
            DrillError("该演练记录已不存在，未执行任何操作。")
        )
    return JSONResponse({"ok": True, "drill": store.snapshot(drill)})


@app.post("/api/drills/{drill_id}/release", response_class=JSONResponse)
def api_release(drill_id: str, token: str = Form(...)) -> JSONResponse:
    try:
        result = store.release(drill_id, token)
    except DrillError as exc:
        return _json_error(exc)
    return JSONResponse(
        {
            "ok": True,
            "release": result,
            "drill": store.snapshot(store.require(drill_id)),
        }
    )


@app.post("/api/drills/{drill_id}/end", response_class=JSONResponse)
def api_end(drill_id: str, token: str = Form(...)) -> JSONResponse:
    try:
        store.end(drill_id, token)
    except DrillError as exc:
        return _json_error(exc)
    return JSONResponse({"ok": True, "drill": store.snapshot(store.require(drill_id))})


@app.get("/api/plans/{plan_id}", response_class=JSONResponse)
def api_plan(plan_id: str) -> JSONResponse:
    plan_round = plan_store.get(plan_id)
    if plan_round is None:
        return _json_error(PlanError("该计划诊断记录已不存在，未执行任何操作。"))
    return JSONResponse(
        {
            "ok": True,
            "plan": plan_store.snapshot(plan_round),
            "services": _plan_services(),
        }
    )


@app.post("/api/plans/{plan_id}/continue", response_class=JSONResponse)
def api_plan_continue(plan_id: str, token: str = Form(...)) -> JSONResponse:
    try:
        plan_store.continue_round(plan_id, token)
    except PlanError as exc:
        return _json_error(exc)
    return JSONResponse({"ok": True, "plan": plan_store.snapshot(plan_store.require(plan_id))})


@app.post("/api/plans/{plan_id}/sample", response_class=JSONResponse)
def api_plan_sample(plan_id: str, token: str = Form(...)) -> JSONResponse:
    try:
        plan_store.submit_sample(plan_id, token)
    except PlanError as exc:
        return _json_error(exc)
    return JSONResponse({"ok": True, "plan": plan_store.snapshot(plan_store.require(plan_id))})


@app.post("/api/plans/{plan_id}/cancel", response_class=JSONResponse)
def api_plan_cancel(plan_id: str, token: str = Form(...)) -> JSONResponse:
    try:
        plan_store.cancel(plan_id, token)
    except PlanError as exc:
        return _json_error(exc)
    return JSONResponse({"ok": True, "plan": plan_store.snapshot(plan_store.require(plan_id))})


@app.get("/healthz", response_class=JSONResponse)
async def healthz() -> JSONResponse:
    try:
        with connect(application_name="lockdrill:health", autocommit=True) as conn:
            conn.execute("SELECT 1").fetchone()
    except Exception as exc:
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=503)
    active = store.active()
    active_plan = plan_store.active()
    return JSONResponse(
        {
            "ok": True,
            "active_drill_id": active.id if active else None,
            "active_plan_id": active_plan.id if active_plan else None,
        }
    )
