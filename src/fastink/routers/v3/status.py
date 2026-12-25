import asyncio
import time

from fastapi import APIRouter, HTTPException, Query

from fastink.common.logger import logger
from fastink.routers.v2.status_manager import (
    PROBER_STALE_AFTER,
    _check_fs_paths,
    _load_status_data,
)

router = APIRouter(tags=["status"])

_FS_CACHE_TTL = 10.0
_fs_cache: tuple[float, dict] | None = None
_fs_lock = asyncio.Lock()
_STATUS_CACHE_TTL = 5.0
_status_cache: tuple[float, dict] | None = None
_status_lock = asyncio.Lock()


@router.get("/status/health")
async def health():
    return {"status": "ok"}


def _slice_status(data: dict, limit: int) -> dict:
    return {
        **data,
        "probes": [
            {**probe, "points": probe.get("points", [])[-limit:]}
            for probe in data.get("probes", [])
        ],
    }


@router.get("/status")
async def status(limit: int = Query(1440, ge=1, le=1440)):
    global _status_cache
    cached = _status_cache
    if cached is not None and time.monotonic() - cached[0] < _STATUS_CACHE_TTL:
        return _slice_status(cached[1], limit)
    async with _status_lock:
        cached = _status_cache
        if cached is not None and time.monotonic() - cached[0] < _STATUS_CACHE_TTL:
            return _slice_status(cached[1], limit)
        try:
            data = await _load_status_data(1440)
        except Exception:
            logger.exception("v3 status probe load failed")
            raise HTTPException(status_code=502, detail="Status data unavailable")
        data["prober_stale"] = (
            data["last_run"] == 0
            or (time.time() - data["last_run"]) > PROBER_STALE_AFTER
        )
        _status_cache = (time.monotonic(), data)
        return _slice_status(data, limit)


@router.get("/status/fs-health")
async def fs_health():
    global _fs_cache
    now = time.monotonic()
    cached = _fs_cache
    if cached is not None and now - cached[0] < _FS_CACHE_TTL:
        return cached[1]
    async with _fs_lock:
        cached = _fs_cache
        now = time.monotonic()
        if cached is not None and now - cached[0] < _FS_CACHE_TTL:
            return cached[1]
        paths = get_config_paths()
        if not isinstance(paths, list):
            raise HTTPException(
                status_code=400, detail="filesystem_health.paths must be a list"
            )
        if any(
            not (
                isinstance(path, str)
                and path.strip()
                and path.startswith("/")
                and "\x00" not in path
            )
            for path in paths
        ):
            raise HTTPException(
                status_code=400,
                detail="filesystem_health.paths entries must be absolute paths",
            )
        summary = await asyncio.to_thread(_check_fs_paths, paths)
        total = len(summary["paths"])
        healthy = sum(1 for item in summary["paths"] if item["ok"])
        failed = [
            (item["path"], item["reason"])
            for item in summary["paths"]
            if not item["ok"]
        ]
        if failed:
            logger.warning("fs_health: %d/%d path(s) unhealthy: %s", len(failed), total, failed)
        payload = {
            "total": total,
            "healthy": healthy,
            "unhealthy": total - healthy,
            "all_ok": summary["all_ok"],
        }
        _fs_cache = (time.monotonic(), payload)
        return payload


def get_config_paths():
    from fastink.common.config import get_config

    return get_config("filesystem_health", "paths", fallback=[])
