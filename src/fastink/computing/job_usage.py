"""Annual FastINK usage from scheduler accounting and retained job records."""

import json
import math
import shlex
from asyncio import Semaphore, gather, timeout
from collections import Counter
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from starlette.concurrency import run_in_threadpool

from fastink.common.config import get_config
from fastink.common.logger import logger
from fastink.computing.hpc.v2.hpc_job_types import normalize_hpc_job_type
from fastink.computing.tools.common.utils import change_username_to_uid, sub_command
from fastink.computing.tools.db import job_usage as usage_db


@dataclass(frozen=True)
class Usage:
    jobid: str
    job_type: str | None
    started_at: int
    ended_at: int
    cpu_seconds: float | None
    procid: int = 0
    submitted_at: int = 0
    finished: bool = False
    ran: bool = True
    attempt_starts: tuple[int, ...] = ()
    cluster: str = "htcondor"
    allocated_cpus: int | None = None
    restarted: bool = False
    # Unweighted runtime, only when the allocation size is missing. Resolve
    # the job type against the DB before looking up the site's CPU default.
    fallback_runtime: float | None = None

    @property
    def incomplete(self) -> bool:
        # Explicit corrections (never ran, or was re-matched) supersede
        # previous accounting even when the new CPU total is unknown.
        return self.ran and not self.restarted and self.cpu_seconds is None


def _positive_int(value) -> int | None:
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    if isinstance(value, str) and value.strip().isdecimal():
        try:
            value = int(value)
        except ValueError:
            return None
    return value if type(value) is int and 0 < value <= 2**31 - 1 else None


def _default_cpus(jobtypes, cluster: str, job_type: str | None) -> int:
    config = jobtypes.get(job_type) if job_type and isinstance(jobtypes, dict) else None
    if not isinstance(config, dict):
        return 1
    if cluster == "htcondor":
        htc = config.get("htc")
        return (_positive_int(htc.get("RequestCpus")) or 1) if isinstance(htc, dict) else 1
    if cluster == "slurm" and isinstance(config.get("slurm"), dict):
        slurm = config["slurm"]
        # Slurm's cpu setting is --cpus-per-task, not the whole allocation.
        cpu = _positive_int(slurm.get("cpu"))
        tasks = _positive_int(slurm.get("ntasks", 1))
        if cpu and tasks:
            return cpu * tasks
    return 1


def _window_runtime(runtime: float | None, start: int, end: int, year_start: int, now: int) -> float | None:
    if runtime is None or runtime < 0 or runtime > end - start:
        return None
    if start >= year_start and end <= now:
        return runtime
    # Only continuous allocations can be split at a reporting boundary.
    if runtime == end - start:
        return max(0, min(end, now) - max(start, year_start))
    return None


def _report_timezone() -> ZoneInfo:
    cron = get_config("crond", fallback={}) or {}
    return ZoneInfo((cron.get("stack_jobs") or {}).get("timezone") or "UTC")


def _configured_clusters() -> set[str]:
    clusters = get_config("computing", "cluster_list", fallback=["htcondor"])
    if isinstance(clusters, str):
        clusters = clusters.split(",")
    return {entry.strip() for entry in clusters or [] if entry.strip()}


def _epoch(value: str, tz: ZoneInfo) -> int | None:
    if value in ("", "None", "Unknown", "N/A"):
        return None
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=tz)
    return int(parsed.timestamp())


def _nonnegative(value) -> float | None:
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        return None
    if not math.isfinite(value) or value < 0:
        return None
    return value


_CONDOR_ATTRS = (
    "Owner", "ClusterId", "ProcId", "QDate", "JobStartDate", "JobCurrentStartDate",
    "EnteredCurrentStatus", "CompletionDate", "JobStatus", "HepJob_JobType",
    "FastINK_JobType", "CpusProvisioned",
    "RemoteWallClockTime", "CumulativeSuspensionTime", "NumJobStarts",
)
_USAGE_JOB_LIMIT = 25000
_CONDOR_TERMINAL = "(JobStatus == 3 || JobStatus == 4)"
_CONDOR_END = "ifThenElse(CompletionDate =?= UNDEFINED || CompletionDate <= 0, EnteredCurrentStatus, CompletionDate)"
_scheduler_queries = Semaphore(4)


class AccountingLimitExceeded(ValueError):
    pass


def _condor_hosts() -> tuple[str, str]:
    return (
        get_config("computing", "schedd_host", fallback=""),
        get_config("computing", "cm_host", fallback=""),
    )


async def _query_condor(command: str, schedd: str, pool: str, constraint: str):
    args = [command]
    if schedd:
        args += ["-name", schedd]
    if pool:
        args += ["-pool", pool]
    if command == "condor_q":
        args.append("-allusers")
    args += ["-constraint", constraint, "-limit", str(_USAGE_JOB_LIMIT + 1)]
    args += ["-json", "-attributes", ",".join(_CONDOR_ATTRS)]
    stdout = await _accounting_command(args)
    rows = json.loads(stdout or b"[]")
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise ValueError("Invalid HTCondor accounting response")
    if len(rows) > _USAGE_JOB_LIMIT:
        raise AccountingLimitExceeded("HTCondor accounting result exceeds the query limit")
    return rows


async def _accounting_command(args: list[str]) -> bytes:
    async with timeout(2):
        await _scheduler_queries.acquire()
    try:
        return await sub_command(
            shlex.join(args), 8, "Job accounting query failed", "Job accounting timed out",
        )
    finally:
        _scheduler_queries.release()


def _condor_usage(ad: dict, year_start: int, now: int, *, history: bool) -> Usage | None:
    start = ad.get("JobStartDate")
    submitted = ad.get("QDate")
    jobid = ad.get("ClusterId")
    procid = ad.get("ProcId")
    if not all(type(value) is int for value in (submitted, jobid, procid)):
        return None
    if submitted <= 0 or submitted >= now:
        return None
    state = ad.get("JobStatus")
    cpus = _positive_int(ad.get("CpusProvisioned"))
    runtime = _nonnegative(ad.get("RemoteWallClockTime"))
    starts = ad.get("NumJobStarts")
    completed = ad.get("CompletionDate")
    end = now
    if history:
        end = completed if type(completed) is int and completed > 0 else ad.get("EnteredCurrentStatus")
    job_type = ad.get("HepJob_JobType") or ad.get("FastINK_JobType")
    if type(end) is not int or end < year_start:
        return None
    if not start and history and end >= submitted and runtime in (None, 0) and starts in (None, 0):
        # Old DB reconciliation can store QDate as the start of a job
        # that never ran. Terminal evidence overrides that fallback.
        return Usage(str(jobid), job_type, submitted, end, None, procid, submitted, True, False)
    if type(start) is not int or start <= 0 or start >= now or end < start:
        return None
    if start < year_start and end == year_start:
        return None

    # A terminal ad reports cumulative allocation time. For a live job
    # the current execution has yet to be included in RemoteWallClockTime.
    # A re-matched job only reports the most recent allocation size.
    elapsed = None
    if history and state in (3, 4) and starts == 1:
        elapsed = _window_runtime(runtime, start, end, year_start, now)
    elif starts == 1 and not history and state == 2:
        current_start = ad.get("JobCurrentStartDate")
        suspension = _nonnegative(ad.get("CumulativeSuspensionTime"))
        if current_start == start and suspension == 0 and runtime == 0:
            elapsed = now - max(start, year_start)
    seconds = elapsed * cpus if cpus and elapsed is not None else None
    return Usage(
        str(jobid), job_type, start, end, seconds,
        procid, submitted, history,
        allocated_cpus=cpus if starts == 1 else None,
        restarted=type(starts) is int and starts > 1,
        fallback_runtime=elapsed if not cpus else None,
    )


async def _condor_jobs(username: str, schedd: str, pool: str, year_start: int, now: int):
    owner = json.dumps(username)
    constraint = f"Owner == {owner} && QDate < {now}"
    jobs, unavailable = {}, False
    # Read the queue first. A job completing during the request can appear
    # twice, in which case the terminal scheduler record replaces the live one.
    for command, history, extra in (
        ("condor_q", False, " && JobStartDate > 0"),
        ("condor_history", True, f" && {_CONDOR_END} >= {year_start} && {_CONDOR_TERMINAL}"),
    ):
        try:
            rows = await _query_condor(command, schedd, pool, constraint + extra)
        except Exception as error:
            logger.warning("Annual accounting unavailable from %s: %s", command, error)
            unavailable = True
            continue
        for ad in rows:
            if ad.get("Owner") != username:
                continue
            job = _condor_usage(ad, year_start, now, history=history)
            if job is not None:
                key = (job.jobid, job.procid, job.submitted_at)
                live = jobs.get(key)
                if live and not job.job_type:
                    job = replace(job, job_type=live.job_type)
                # A job can finish between the two queries. Reuse the live
                # allocation for the same attempt, with the final runtime.
                if (history and job.fallback_runtime is not None and live and not live.finished
                        and live.allocated_cpus and live.started_at == job.started_at):
                    job = replace(
                        job, allocated_cpus=live.allocated_cpus,
                        cpu_seconds=job.fallback_runtime * live.allocated_cpus, fallback_runtime=None,
                    )
                jobs[key] = job
    return jobs, unavailable


async def _slurm_jobs(username: str, uid: int, tz: ZoneInfo, year_start: int, now: int) -> list[Usage]:
    start = datetime.fromtimestamp(year_start, tz).strftime("%Y-%m-%dT%H:%M:%S")
    end = datetime.fromtimestamp(now, tz).strftime("%Y-%m-%dT%H:%M:%S")
    args = [
        "env", f"TZ={tz.key}", "SLURM_TIME_FORMAT=standard",
        "sacct", "-X", "-n", "-P", "-D", "-S", start, "-E", end,
        "--uid", str(uid),
        "--format=JobIDRaw,User%64,UID,WCKey%64,AdminComment%64,Submit,Start,End,CPUTimeRAW,ElapsedRaw,AllocCPUS,Restarts,State",
    ]
    stdout = await _accounting_command(args)
    lines = stdout.decode().splitlines()
    if len(lines) > _USAGE_JOB_LIMIT:
        raise ValueError("Slurm accounting result exceeds the query limit")

    attempts = {}
    for line in lines:
        jobid, owner, user_id, wckey, tail = line.split("|", 4)
        comment, submitted, started, ended, seconds, elapsed, cpus, restarts, state = tail.rsplit("|", 8)
        if owner != username or user_id != str(uid) or state.startswith(("PENDING", "RESIZING")):
            continue
        start_time = _epoch(started, tz)
        recorded_end = _epoch(ended, tz)
        end_time = recorded_end or now
        submit_time = _epoch(submitted, tz) or 0
        # Keep terminal evidence through reconciliation. Discarding it here
        # can turn a cancelled job's legacy queue timestamps into CPU hours.
        never_ran = (
            recorded_end is not None and cpus == "0" and elapsed == "0"
            and (start_time is None or start_time == recorded_end)
        )
        if never_ran and submit_time:
            start_time = submit_time
        if start_time is None or start_time >= now or end_time < max(start_time, year_start):
            continue
        if start_time < year_start and end_time == year_start:
            continue
        job_type = normalize_hpc_job_type(wckey, comment) or None
        cpu_seconds = fallback_runtime = None
        allocated = _positive_int(cpus)
        if elapsed.isdecimal():
            duration = int(elapsed)
            if recorded_end is None and state == "RUNNING":
                # sacct observes a live job after the request's as_of time.
                duration = min(duration, now - start_time)
            runtime = _window_runtime(duration, start_time, end_time, year_start, now)
            if runtime is not None:
                if not allocated:
                    fallback_runtime = runtime
                elif seconds.isdecimal() and int(seconds) == int(elapsed) * allocated:
                    cpu_seconds = runtime * allocated
        job = Usage(
            jobid, job_type, start_time, end_time, cpu_seconds, submitted_at=submit_time,
            cluster="slurm", fallback_runtime=fallback_runtime, ran=not never_ran,
        )
        # sacct -D can return multiple rows for the same job generation.
        key = (jobid, submit_time)
        if key in attempts and attempts[key][0] != job:
            # Conflicting rows describe one generation, but sacct did not
            # give us an unambiguous allocation to report for that generation.
            job = replace(job, ran=job.ran or attempts[key][0].ran, cpu_seconds=None, fallback_runtime=None)
        attempts[key] = (job, int(restarts) if restarts.isdecimal() else 0)

    jobs = []
    groups = {}
    for job, restarts in attempts.values():
        groups.setdefault(job.jobid, []).append((job, restarts))
    for group in groups.values():
        for job, restarts in sorted(group, key=lambda item: item[0].submitted_at):
            if restarts and jobs and jobs[-1].jobid == job.jobid:
                previous = jobs[-1]
                jobs[-1] = replace(
                    previous, job_type=job.job_type or previous.job_type,
                    ran=previous.ran or job.ran,
                    ended_at=max(previous.ended_at, job.ended_at), cpu_seconds=None, fallback_runtime=None,
                    attempt_starts=(*previous.attempt_starts, job.started_at),
                )
            else:
                jobs.append(replace(job, cpu_seconds=None, fallback_runtime=None) if restarts else job)
    return jobs


def _archived_usage(row, year_start: int, now: int) -> Usage:
    cpu_seconds = row["cpu_seconds"]
    fallback_runtime = _window_runtime(
        row.get("fallback_runtime"), row["started_at"], row["ended_at"], year_start, now,
    )
    if row["started_at"] < year_start or row["ended_at"] > now:
        cpus = row["continuous_cpus"]
        elapsed = min(row["ended_at"], now) - max(row["started_at"], year_start)
        cpu_seconds = max(0, elapsed) * cpus if cpus is not None else None
    return Usage(
        str(row["jobid"]), row["job_type"], row["started_at"], row["ended_at"],
        cpu_seconds, row["procid"], row["submitted_at"], True, row["ran"],
        fallback_runtime=fallback_runtime, allocated_cpus=row.get("allocated_cpus"),
    )


def _reconcile(records, scheduler_jobs, tz: ZoneInfo, year_start: int, now: int):
    by_id = {}
    for cluster, job in scheduler_jobs:
        by_id.setdefault((cluster, job.jobid), []).append(job)

    for row in records:
        jobid = str(row.jobid)
        start = int(row.job_start_time.replace(tzinfo=tz).timestamp())
        end = int(row.job_end_time.replace(tzinfo=tz).timestamp()) if row.job_end_time else None
        matches = by_id.get((row.clusterid, jobid), [])
        recorded = int(row.created_at.replace(tzinfo=timezone.utc).timestamp())
        account_created = row.account_created_at
        owner_confirmed = row.owner_confirmed or (
            account_created is not None
            and min(start, recorded) >= account_created.replace(tzinfo=timezone.utc).timestamp()
        )
        # Operational rows have no scheduler submit ID. Match on actual start
        # or the registration time; keep older reused scheduler IDs distinct.
        generations = {
            job.submitted_at for job in matches
            if any(abs(attempt - start) <= 2 for attempt in (job.started_at, *job.attempt_starts))
        }
        if not generations:
            generations = {
                job.submitted_at for job in matches
                if job.submitted_at and 0 <= recorded - job.submitted_at <= 60
            }
        matched = [job for job in matches if len(generations) == 1 and job.submitted_at in generations]
        if matched:
            for job in matched:
                if not job.job_type and row.job_type and owner_confirmed:
                    yield replace(job, job_type=row.job_type)
                elif job.job_type or owner_confirmed:
                    yield job
                matches.remove(job)
        elif owner_confirmed and (
            (start >= year_start and (end is None or end >= start))
            or (end is not None and end > year_start and end >= start)
        ):
            # Without a live scheduler record an open-ended DB row may be
            # stale. Only a complete interval supplies a usable duration.
            elapsed = min(end, now) - max(start, year_start) if end is not None else None
            yield Usage(
                jobid, row.job_type, start, end or now, None, cluster=row.clusterid,
                fallback_runtime=elapsed,
            )

    for matches in by_id.values():
        yield from (job for job in matches if job.job_type)


def _summarize(jobs, year: int, start: datetime, now: datetime, unavailable_clusters: list[str]):
    by_type = Counter()
    seconds = []
    fallback_jobs = 0
    jobtypes = get_config("jobtype", fallback={})
    for job in jobs:
        if not job.ran:
            continue
        by_type[job.job_type or "unknown"] += 1
        if job.cpu_seconds is not None:
            seconds.append(job.cpu_seconds)
        elif job.fallback_runtime is not None and job.fallback_runtime > 0:
            seconds.append(job.fallback_runtime * _default_cpus(jobtypes, job.cluster, job.job_type))
            fallback_jobs += 1
    count = by_type.total()
    return {
        "year": year,
        "window_start": start.isoformat(),
        "as_of": now.isoformat(),
        "job_count": count,
        "jobs_by_type": dict(sorted(by_type.items())),
        "cpu_core_hours": (
            round(math.fsum(seconds) / 3600, 4)
            if seconds or (not count and not unavailable_clusters)
            else None
        ),
        "cpu_hours_covered_jobs": len(seconds),
        "cpu_hours_fallback_jobs": fallback_jobs,
        "cpu_hours_missing_jobs": count - len(seconds),
        "unavailable_clusters": unavailable_clusters,
    }


async def get_annual_job_usage(username: str) -> dict:
    tz = _report_timezone()
    now = datetime.now(tz).replace(microsecond=0)
    start = datetime(now.year, 1, 1, tzinfo=tz)
    start_ts, now_ts = int(start.timestamp()), int(now.timestamp())
    uid = await run_in_threadpool(change_username_to_uid, username)
    clusters = _configured_clusters()
    jobs = []
    unavailable = []
    schedd, pool = _condor_hosts() if "htcondor" in clusters else ("", "")

    records = await run_in_threadpool(
        usage_db.get_recorded_jobs, uid, username, start.replace(tzinfo=None), now.replace(tzinfo=None),
    )

    async def condor():
        try:
            archive = await run_in_threadpool(
                usage_db.get_completed_jobs, uid, username, schedd, start_ts, now_ts,
            )
        except Exception:
            logger.exception("Retained HTCondor accounting unavailable")
            unavailable.append("htcondor")
            archive = []
        condor_jobs = {
            (str(row["jobid"]), row["procid"], row["submitted_at"]): _archived_usage(row, start_ts, now_ts)
            for row in archive
        }
        current, partial = await _condor_jobs(username, schedd, pool, start_ts, now_ts)
        for key, job in current.items():
            saved = condor_jobs.get(key)
            if saved and not job.finished:
                continue
            if saved and not job.job_type:
                job = replace(job, job_type=saved.job_type)
            if saved and job.incomplete:
                if saved.cpu_seconds is not None:
                    continue
                if (saved.started_at, saved.ended_at) == (job.started_at, job.ended_at):
                    if job.fallback_runtime is not None and saved.allocated_cpus:
                        job = replace(job, cpu_seconds=job.fallback_runtime * saved.allocated_cpus,
                                      allocated_cpus=saved.allocated_cpus, fallback_runtime=None)
                    elif saved.fallback_runtime is not None and job.allocated_cpus:
                        job = replace(job, cpu_seconds=saved.fallback_runtime * job.allocated_cpus)
                    elif saved.fallback_runtime is not None and job.fallback_runtime is None:
                        continue
            condor_jobs[key] = job
        if partial and "htcondor" not in unavailable:
            unavailable.append("htcondor")
        jobs.extend(("htcondor", job) for job in condor_jobs.values())

    async def slurm():
        try:
            jobs.extend(("slurm", job) for job in await _slurm_jobs(username, uid, tz, start_ts, now_ts))
        except Exception:
            logger.exception("Annual Slurm accounting unavailable")
            unavailable.append("slurm")

    sources = {"htcondor": condor, "slurm": slurm}
    await gather(*(sources[cluster]() for cluster in sorted(clusters & sources.keys())))
    return _summarize(
        _reconcile(records, jobs, tz, start_ts, now_ts), now.year, start, now, sorted(unavailable),
    )
