#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Aggregate interactive-job concurrency from ``job_info_table`` into Redis.

For every job type known to the deployment (see ``stack_jobtypes``) this job
counts, per finished time bucket, how many jobs were running, and writes
``{jobtype}_list_new`` as ``{"<start_epoch>:<end_epoch>": count}``.

The bucket keys are absolute epochs so the UI can render them in the
browser's local timezone; ``crond.stack_jobs.timezone`` only defines how the
naive ``job_info_table`` DATETIME values are interpreted (default: the
deployment timezone in ``config.yml``).

The dashboard reader is :mod:`fastink.computing.htc.job_stack`; the writer
and reader share the same job-type list so their keys cannot drift.
"""

import asyncio
import json
import os
from datetime import datetime, timedelta
from typing import Dict, Optional, Tuple

import pymysql
import pytz
from redis.asyncio import Redis

from fastink.common.config import get_config
from fastink.common.logger import logger
from fastink.computing.htc.job_stack import stack_jobtypes


DEFAULT_TIMEZONE = "UTC"
DEFAULT_WINDOW_HOURS = 24
DEFAULT_BUCKET_MINUTES = 30
DEFAULT_CLUSTERID = ""
QUERY_TIMEOUT_SECONDS = 120


def _stack_int(stack_cfg: Dict, key: str, default: int) -> int:
    """Config int with ``None``/empty meaning "use the default".

    A plain ``int(value or default)`` would also turn a configured ``0`` into
    the default, making the positive-value check below unreachable.
    """
    raw = stack_cfg.get(key)
    return default if raw is None or raw == "" else int(raw)


def _stack_config() -> Tuple[object, int, int, str]:
    """Return ``(tz, window_hours, bucket_seconds, clusterid)`` from config."""
    cfg = get_config("crond", fallback={}) or {}
    stack_cfg = cfg.get("stack_jobs", {}) or {}
    tz_name = str(stack_cfg.get("timezone") or DEFAULT_TIMEZONE)
    try:
        tz = pytz.timezone(tz_name)
    except pytz.UnknownTimeZoneError as exc:
        raise ValueError(
            f"crond.stack_jobs.timezone is invalid: {tz_name!r}"
        ) from exc

    window_hours = _stack_int(stack_cfg, "window_hours", DEFAULT_WINDOW_HOURS)
    bucket_minutes = _stack_int(stack_cfg, "bucket_minutes", DEFAULT_BUCKET_MINUTES)
    if window_hours <= 0 or bucket_minutes <= 0:
        raise ValueError(
            "crond.stack_jobs.window_hours and bucket_minutes must be positive"
        )
    if bucket_minutes > 24 * 60:
        raise ValueError("crond.stack_jobs.bucket_minutes must be <= 1440")

    clusterid = str(stack_cfg.get("clusterid") or DEFAULT_CLUSTERID)
    return tz, window_hours, bucket_minutes * 60, clusterid


def to_aware(dt: datetime, tz) -> datetime:
    if dt.tzinfo is None:
        # A naive job_info_table DATETIME has no UTC offset or DST fold.
        # The repeated fall-back hour is inherently ambiguous; choose
        # standard time explicitly.  Sites observing DST should store UTC
        # (or use a fixed-offset timezone) if exact fold handling matters.
        return tz.localize(dt, is_dst=False)
    return dt.astimezone(tz)


def to_naive(dt: datetime, tz) -> datetime:
    """Aware -> naive site local time, for MySQL DATETIME comparison."""
    return dt.astimezone(tz).replace(tzinfo=None)


def floor_to_bucket(dt: datetime, tz, bucket_seconds: int) -> datetime:
    """Floor to the bucket start, aligned on the absolute epoch."""
    aware = to_aware(dt, tz)
    start_ts = (int(aware.timestamp()) // bucket_seconds) * bucket_seconds
    return datetime.fromtimestamp(start_ts, tz)


def ceil_to_bucket(dt: datetime, tz, bucket_seconds: int) -> datetime:
    return floor_to_bucket(dt, tz, bucket_seconds) + timedelta(seconds=bucket_seconds)


def bucket_key(dt: datetime, tz, bucket_seconds: int) -> str:
    """Return the absolute ``start:end`` epoch key for a moment."""
    left = floor_to_bucket(dt, tz, bucket_seconds)
    right = left + timedelta(seconds=bucket_seconds)
    return f"{int(left.timestamp())}:{int(right.timestamp())}"


def iter_buckets(start: datetime, end: datetime, tz, bucket_seconds: int):
    """Yield bucket starts covering ``[start, end)``.

    Iterating on absolute epochs keeps the buckets correct across DST
    transitions; the aware datetime is only used for the SQL parameters.
    """
    start_ts = int(floor_to_bucket(start, tz, bucket_seconds).timestamp())
    end_ts = int(to_aware(end, tz).timestamp())
    for ts in range(start_ts, end_ts, bucket_seconds):
        yield datetime.fromtimestamp(ts, tz)


def create_buckets(
    now: datetime,
    tz,
    window_hours: int,
    bucket_seconds: int,
) -> Tuple[Dict[str, int], datetime, datetime]:
    """Build the bucket dict ending at the next boundary.

    Keys are produced by :func:`bucket_key` on the epoch grid, i.e. exactly
    the keys the counting loop produces.  Building ``start:end`` by hand is
    only equivalent when ``window_hours * 3600`` is a multiple of the bucket
    width; otherwise the hand-built keys are offset from the grid and every
    count silently misses (all-zero chart).  With this construction a window
    that is not a multiple of the bucket width simply covers the extra edge
    buckets.
    """
    end_aw = ceil_to_bucket(now, tz, bucket_seconds)
    start_aw = floor_to_bucket(
        end_aw - timedelta(hours=window_hours), tz, bucket_seconds
    )
    buckets: Dict[str, int] = {
        bucket_key(t, tz, bucket_seconds): 0
        for t in iter_buckets(start_aw, end_aw, tz, bucket_seconds)
    }
    return buckets, start_aw, end_aw


def _get_mysql_conn():
    return pymysql.connect(
        host=os.getenv("MySQL_HOST", "127.0.0.1"),
        port=int(os.getenv("MySQL_PORT", 3306)),
        user=os.getenv("MySQL_USER", ""),
        password=os.getenv("MySQL_PASSWORD", ""),
        database=os.getenv("MySQL_DATABASE", ""),
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=True,
    )


def ink_omat_halfhour_concurrency_mysql_precise(
    jobtype: str,
    clusterid: Optional[str],
    tz,
    window_hours: int,
    bucket_seconds: int,
    now: datetime,
) -> Dict[str, int]:
    buckets, window_start_aw, window_end_aw = create_buckets(
        now, tz, window_hours, bucket_seconds
    )
    window_start_nv = to_naive(window_start_aw, tz)
    window_end_nv = to_naive(window_end_aw, tz)

    conn = _get_mysql_conn()
    try:
        with conn.cursor() as cur:
            # Jobs intersecting [window_start, window_end)
            sql = """
                SELECT job_start_time, job_end_time
                  FROM job_info_table
                 WHERE job_type=%s
                   AND job_start_time IS NOT NULL
                   AND job_start_time <= %s
                   AND (job_end_time IS NULL OR job_end_time >= %s)
            """
            params = [jobtype, window_end_nv, window_start_nv]
            if clusterid:
                sql += " AND clusterid=%s"
                params.append(clusterid)

            cur.execute(sql, params)
            for row in cur.fetchall():
                s = to_aware(row["job_start_time"], tz)
                e = (
                    to_aware(row["job_end_time"], tz)
                    if row["job_end_time"]
                    else window_end_aw
                )

                s = max(s, window_start_aw)
                e = min(e, window_end_aw)
                if e <= s:
                    continue

                for t in iter_buckets(s, e, tz, bucket_seconds):
                    key = bucket_key(t, tz, bucket_seconds)
                    if key in buckets:
                        buckets[key] += 1
    finally:
        conn.close()

    return buckets


async def get_stack_job_info(
    r: Redis, tz, window_hours: int, bucket_seconds: int, clusterid: str
) -> int:
    jobtypes = stack_jobtypes()
    now = datetime.now(tz)

    # One MySQL query per job type, run concurrently. A single failing type
    # keeps its previous Redis value; a whole-gather timeout keeps all values.
    try:
        results = await asyncio.wait_for(
            asyncio.gather(
                *[
                    asyncio.to_thread(
                        ink_omat_halfhour_concurrency_mysql_precise,
                        jt,
                        clusterid or None,
                        tz,
                        window_hours,
                        bucket_seconds,
                        now,
                    )
                    for jt in jobtypes
                ],
                return_exceptions=True,
            ),
            timeout=QUERY_TIMEOUT_SECONDS,
        )
    except asyncio.TimeoutError:
        logger.warning(
            "job_stack_crond: concurrency query timed out; keeping previous values"
        )
        return 0

    refreshed = {}
    for jt, buckets in zip(jobtypes, results):
        if isinstance(buckets, BaseException):
            logger.warning(
                "job_stack_crond: %s concurrency query failed, keeping its "
                "previous value: %r",
                jt,
                buckets,
            )
            continue
        refreshed[jt] = buckets

    async with r.pipeline() as pipe:
        for jt, buckets in refreshed.items():
            await pipe.set(f"{jt}_list_new", json.dumps(buckets, ensure_ascii=False))
        await pipe.execute()

    return len(refreshed)


async def update_stack_jobs() -> None:
    """Cron entry point: refresh the stack-chart Redis aggregates."""
    tz, window_hours, bucket_seconds, clusterid = _stack_config()

    r = Redis(
        host=os.getenv("REDIS_HOST", "127.0.0.1"),
        port=int(os.getenv("REDIS_PORT", 6379)),
        password=os.getenv("REDIS_PASSWORD", ""),
        decode_responses=True,
    )
    try:
        refreshed = await get_stack_job_info(
            r, tz, window_hours, bucket_seconds, clusterid
        )
        logger.info("job_stack_crond: refreshed %s job types", refreshed)
    finally:
        await r.aclose()


if __name__ == "__main__":
    asyncio.run(update_stack_jobs())
