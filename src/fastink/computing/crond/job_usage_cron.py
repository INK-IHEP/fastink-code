"""Keep recent HTCondor accounting before scheduler history rotates."""

from datetime import datetime

from starlette.concurrency import run_in_threadpool

from fastink.computing.job_usage import (
    AccountingLimitExceeded, _CONDOR_END, _CONDOR_TERMINAL, _condor_hosts, _condor_usage,
    _configured_clusters, _query_condor, _report_timezone,
)
from fastink.computing.tools.common.utils import change_username_to_uid
from fastink.computing.tools.db import job_usage as usage_db


def _archive_rows(ads, schedd: str, year_start: int, now: int) -> list[dict]:
    rows = []
    owners = {}
    for ad in ads:
        owner = ad.get("Owner")
        # The scan watermark limits completion dates. It must not truncate
        # allocation time: a report can start before the current scan.
        job = _condor_usage(ad, 0, now, history=True)
        if not owner or job is None or not job.job_type or not year_start <= job.ended_at <= now:
            continue
        if owner not in owners:
            try:
                owners[owner] = change_username_to_uid(owner)
            except ValueError:
                owners[owner] = None
        uid = owners[owner]
        if uid is None:
            continue
        is_continuous = (
            job.cpu_seconds is not None
            and ad.get("RemoteWallClockTime") == job.ended_at - job.started_at
        )
        rows.append({
            "schedd": schedd,
            "jobid": int(job.jobid),
            "procid": job.procid,
            "submitted_at": job.submitted_at,
            "uid": uid,
            "owner": owner,
            "job_type": job.job_type,
            "started_at": job.started_at,
            "ended_at": job.ended_at,
            "ran": job.ran,
            "incomplete": job.incomplete,
            "allocated_cpus": job.allocated_cpus,
            "cpu_seconds": round(job.cpu_seconds) if job.cpu_seconds is not None else None,
            "continuous_cpus": job.allocated_cpus if is_continuous else None,
            "fallback_runtime": job.fallback_runtime,
        })
    return rows


async def archive_completed_jobs() -> None:
    if "htcondor" not in _configured_clusters():
        return
    tz = _report_timezone()
    dt = datetime.now(tz)
    now = int(dt.timestamp())
    year_start = int(datetime(dt.year, 1, 1, tzinfo=tz).timestamp())
    previous_year = int(datetime(dt.year - 1, 1, 1, tzinfo=tz).timestamp())
    schedd, pool = _condor_hosts()
    latest = await run_in_threadpool(usage_db.latest_completion, schedd)
    # Re-read a day so delayed scheduler history updates and boundary
    # timestamps can be picked up on a later run.
    since = max(previous_year, latest - 86400) if latest else year_start
    windows = [(since, now + 1)]
    while windows:
        left, right = windows.pop()
        try:
            ads = await _query_condor(
                "condor_history", schedd, pool,
                f"{_CONDOR_END} >= {left} && {_CONDOR_END} < {right} "
                f"&& {_CONDOR_TERMINAL} "
                '&& (HepJob_JobType =!= undefined || FastINK_JobType =!= undefined)',
            )
        except AccountingLimitExceeded:
            if right - left <= 1:
                raise
            midpoint = (left + right) // 2
            # Finish the earlier half before advancing the saved watermark.
            windows.extend([(midpoint, right), (left, midpoint)])
            continue
        rows = await run_in_threadpool(_archive_rows, ads, schedd, since, now)
        if rows:
            await run_in_threadpool(usage_db.record_completed_jobs, rows)
