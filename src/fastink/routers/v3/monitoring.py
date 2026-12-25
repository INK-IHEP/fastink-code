import asyncio

from fastapi import APIRouter, HTTPException, Query
from async_timeout import timeout

from fastink.auth.principal import Principal
from fastink.auth.scopes import require_scope
from fastink.common.config import get_config
from fastink.common.logger import logger
from fastink.computing.htc.job_stack import get_job_stack_data
from fastink.routers.v2.app_manager import _resolve_app_plugin_module

router = APIRouter(tags=["monitoring"])


@router.get("/monitoring/jobs/statistics")
async def job_statistics(
    cluster_id: str | None = Query(None),
    query_type: str | None = Query(None),
    principal: Principal = require_scope("monitoring:read"),
):
    if not get_config("app", "plugins", fallback=""):
        return None
    try:
        async with timeout(30):
            plugin = _resolve_app_plugin_module()
            return await plugin.get_cluster_stack_data(cluster_id, query_type)
    except asyncio.TimeoutError:
        raise HTTPException(status_code=504, detail="Monitoring query timed out")
    except Exception:
        logger.exception("v3 monitoring statistics failed")
        raise HTTPException(status_code=502, detail="Monitoring query failed")


@router.get("/monitoring/stackjobs")
async def stack_jobs(
    principal: Principal = require_scope("monitoring:read"),
):
    try:
        async with timeout(30):
            return await get_job_stack_data()
    except asyncio.TimeoutError:
        raise HTTPException(status_code=504, detail="Monitoring query timed out")
    except Exception:
        logger.exception("v3 monitoring stackjobs failed")
        raise HTTPException(status_code=502, detail="Monitoring query failed")
