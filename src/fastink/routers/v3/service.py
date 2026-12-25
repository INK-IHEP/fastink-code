from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field, constr

from fastink.auth.principal import Principal
from fastink.auth.scopes import require_scope
from fastink.common.logger import logger
from fastink.service.code_datadir import ensure_code_datadir
from fastink.service.monitor import get_job_monitor_url, get_monitor_url
from fastink.service.openclaw import get_openclaw_template, sync_openclaw_models
from fastink.service.openclaw_schema import OpenClawSyncRequest
from fastink.service.rootbrowse import access_rootfile

router = APIRouter(tags=["service"])

NonEmptyString = constr(strip_whitespace=True, min_length=1)


class RootFileRequest(BaseModel):
    workdir: NonEmptyString
    filename: NonEmptyString


class JobMonitorRequest(BaseModel):
    job_id: int = Field(gt=0)


@router.post("/service/access_rootfile")
async def access_root(
    body: RootFileRequest,
    principal: Principal = require_scope("files:read", user_only=True),
):
    if not body.filename.endswith(".root"):
        raise HTTPException(status_code=400, detail="filename must end with .root")
    try:
        url = await access_rootfile(
            principal.username, body.workdir, body.filename, is_private=True
        )
    except Exception:
        logger.exception("v3 rootfile access failed")
        raise HTTPException(status_code=502, detail="Root file access failed")
    return {"url": url}


@router.get("/service/monitor-url")
async def monitor_url(
    principal: Principal = require_scope("monitoring:read"),
):
    return {"url": get_monitor_url()}


@router.post("/service/jobs-monitor-url")
async def job_monitor_url(
    body: JobMonitorRequest,
    principal: Principal = require_scope("monitoring:read"),
):
    return {"url": get_job_monitor_url(body.job_id)}


@router.get("/service/openclaw/template")
async def openclaw_template(
    principal: Principal = require_scope("service:openclaw", user_only=True),
):
    try:
        return await get_openclaw_template(principal.username)
    except Exception:
        logger.exception("v3 openclaw template failed")
        raise HTTPException(status_code=502, detail="OpenClaw template unavailable")


@router.post("/service/openclaw/sync-models")
async def sync_openclaw(
    body: OpenClawSyncRequest,
    principal: Principal = require_scope("service:openclaw", user_only=True),
):
    try:
        return await sync_openclaw_models(principal.username, body)
    except Exception:
        logger.exception("v3 openclaw model sync failed")
        raise HTTPException(status_code=502, detail="OpenClaw model sync failed")


@router.post("/service/code/ensure-datadir")
async def ensure_datadir(
    principal: Principal = require_scope("service:openclaw", user_only=True),
):
    try:
        return await ensure_code_datadir(principal.username)
    except Exception:
        logger.exception("v3 code datadir ensure failed")
        raise HTTPException(status_code=502, detail="Code data directory setup failed")
