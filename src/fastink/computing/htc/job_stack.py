"""Stacked interactive-job counts for the dashboard chart.

The aggregates are written by
``fastink.computing.crond.job_stack_cron`` from ``job_info_table`` into
Redis; this module only reads the per-jobtype keys.  It intentionally has
no dependency on ``app.plugins``: the source is the backend job table, not
a site-specific monitoring service.
"""

import json
from typing import Any, Dict, List, Optional

from fastink.computing.htc.htc_system_jobs import system_jobtypes
from fastink.inkdb.inkredis import redis_connect


def stack_jobtypes() -> List[str]:
    """Job types sampled by the cron and read by the chart.

    Same list as the system totals: the app registry (built-in and plugin
    apps) unioned with the site ``jobtype`` overrides.  Keying off the config
    section alone left a generic deploy charting only ``atmo``.
    """
    return system_jobtypes()


def _safe_json_load(raw: Optional[str], default: Any) -> Any:
    if raw is None:
        return default
    try:
        return json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        return default


async def get_job_stack_data() -> Dict[str, Any]:
    """Return ``{jobtype: {bucket: count}}`` from Redis."""
    jobtypes = stack_jobtypes()
    r = redis_connect()
    try:
        raw_vals = await r.mget(*[f"{jt}_list_new" for jt in jobtypes])
    finally:
        await r.aclose()

    return {
        jt: _safe_json_load(raw, {})
        for jt, raw in zip(jobtypes, raw_vals)
    }
