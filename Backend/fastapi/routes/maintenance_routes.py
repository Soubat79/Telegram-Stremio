"""Maintenance router — admin control over the automatic maintenance engine.

Endpoints (admin session required — same login as the Web UI):

  POST /api/admin/tools/maintenance/run
       body: {} | {"jobs": ["merge_chunks", "heal_metadata", "cleanup"]}
       Start a maintenance pass in the background. With no jobs list, all
       three jobs run (regardless of the per-job schedule toggles — this is
       an explicit manual pass).

  GET  /api/admin/tools/maintenance/status
       Live status: running flag, jobs of the current/last pass, results,
       next scheduled run.

  POST /api/admin/tools/maintenance/cancel
       Stop after the current document / episode. Never kills a DB write
       half-way through.
"""
from __future__ import annotations

import asyncio

from fastapi import APIRouter, Depends

from Backend.fastapi.security.credentials import require_auth
from Backend.helper.maintenance import MAINTENANCE_JOBS, run_maintenance_once

maintenance_router = APIRouter()
_TASK: asyncio.Task | None = None


@maintenance_router.post("/api/admin/tools/maintenance/run")
async def start_maintenance(payload: dict = None, _: bool = Depends(require_auth)):
    global _TASK
    payload = payload or {}
    jobs = payload.get("jobs")
    if jobs is not None:
        if not isinstance(jobs, list) or any(j not in MAINTENANCE_JOBS for j in jobs):
            return {
                "ok": False,
                "message": f"jobs must be a list drawn from {list(MAINTENANCE_JOBS)}",
            }
        if not jobs:
            return {"ok": False, "message": "jobs list must not be empty — omit it to run everything"}

    if _TASK is not None and not _TASK.done():
        _TASK.cancel()

    _TASK = asyncio.get_event_loop().create_task(run_maintenance_once(jobs=jobs, reason="manual"))
    return {"ok": True, "message": "Maintenance pass started.", "jobs": jobs or list(MAINTENANCE_JOBS)}


@maintenance_router.get("/api/admin/tools/maintenance/status")
async def get_maintenance_status(_: bool = Depends(require_auth)):
    from Backend.helper.maintenance import maintenance_status
    from Backend.fastapi.routes.repair_routes import repair_status
    return {"ok": True, "status": maintenance_status(), "repair": repair_status()}


@maintenance_router.post("/api/admin/tools/maintenance/cancel")
async def cancel_maintenance(_: bool = Depends(require_auth)):
    from Backend.helper.maintenance import _STATUS
    from Backend.fastapi.routes.repair_routes import repair_status, _STATUS as REPAIR_STATUS

    if not _STATUS["running"]:
        return {"ok": False, "message": "No maintenance pass is currently running."}
    _STATUS["cancel_requested"] = True
    if repair_status()["running"]:
        REPAIR_STATUS["cancel_requested"] = True
    return {"ok": True, "message": "Cancel requested — the pass stops after the current item."}
