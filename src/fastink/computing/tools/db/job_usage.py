from datetime import datetime

from sqlalchemy import and_, case, func, or_, select, tuple_
from sqlalchemy.dialects.mysql import insert
from sqlalchemy.orm import Session

from fastink.database.sqla.models import CompletedJobUsage, JobInfo, Users
from fastink.database.sqla.session import read_session, transactional_session


@read_session
def get_recorded_jobs(uid: int, owner: str, year_start: datetime, now: datetime, *, session: Session):
    account_created = (
        select(Users.created_at)
        .where(Users.username == owner, Users.uid == uid)
        .scalar_subquery()
    )
    return session.execute(
        select(
            JobInfo.clusterid, JobInfo.jobid, JobInfo.job_type, JobInfo.job_start_time,
            JobInfo.job_end_time, JobInfo.created_at,
            account_created.label("account_created_at"),
            or_(
                JobInfo.job_path.contains(f"/{owner}/.ink/Jobs/", autoescape=True),
                JobInfo.outpath.contains(f"/{owner}/.ink/Jobs/", autoescape=True),
            ).label("owner_confirmed"),
        )
        .where(JobInfo.uid == uid, JobInfo.job_start_time < now)
        .where(
            or_(
                JobInfo.job_start_time >= year_start,
                JobInfo.job_end_time > year_start,
                JobInfo.job_end_time.is_(None),
            )
        )
    ).all()


@read_session
def get_completed_jobs(uid: int, owner: str, schedd: str, year_start: int, now: int, *, session: Session):
    return session.execute(
        select(CompletedJobUsage.__table__)
        .where(
            CompletedJobUsage.uid == uid,
            CompletedJobUsage.owner == owner,
            CompletedJobUsage.schedd == schedd,
            CompletedJobUsage.ended_at >= year_start,
            CompletedJobUsage.started_at < now,
            or_(CompletedJobUsage.ended_at > year_start, CompletedJobUsage.started_at >= year_start),
        )
    ).mappings().all()


@read_session
def latest_completion(schedd: str, *, session: Session) -> int | None:
    return session.scalar(
        select(func.max(CompletedJobUsage.ended_at)).where(CompletedJobUsage.schedd == schedd)
    )


def _combine_observations(rows, session):
    """Join complementary scheduler reads only for the exact same execution."""
    table = CompletedJobUsage.__table__
    fields = ("schedd", "jobid", "procid", "submitted_at", "started_at", "ended_at")
    pending = {
        tuple(row[name] for name in fields): row
        for row in rows
        if row["incomplete"] and (row["allocated_cpus"] or row["fallback_runtime"] is not None)
    }
    if not pending:
        return
    identity = [table.c[name] for name in fields]
    saved = session.execute(
        select(*identity, table.c.fallback_runtime, table.c.allocated_cpus)
        .where(tuple_(*identity).in_(pending.keys()), table.c.cpu_seconds.is_(None))
        .with_for_update()
    )
    for *key, saved_runtime, saved_cpus in saved:
        row = pending[tuple(key)]
        cpus = row["allocated_cpus"] or saved_cpus
        runtime = row["fallback_runtime"] if row["fallback_runtime"] is not None else saved_runtime
        if not cpus or runtime is None:
            continue
        row["cpu_seconds"] = round(runtime * cpus)
        row["allocated_cpus"] = cpus
        row["fallback_runtime"] = None
        if runtime == row["ended_at"] - row["started_at"]:
            row["continuous_cpus"] = cpus
        row["incomplete"] = False


@transactional_session
def record_completed_jobs(rows: list[dict], *, session: Session) -> None:
    # Apply explicit corrections last. The retry metadata is not persisted.
    table = CompletedJobUsage.__table__
    columns = ("job_type", "ran", "continuous_cpus", "allocated_cpus", "fallback_runtime",
               "started_at", "ended_at", "cpu_seconds")
    for offset in range(0, len(rows), 500):
        batch = [row.copy() for row in rows[offset:offset + 500]]
        _combine_observations(batch, session)
        batches = {True: [], False: []}
        for row in batch:
            batches[row.pop("incomplete")].append(row)
        for incomplete, values in batches.items():
            if not values:
                continue
            statement = insert(table).values(values)
            new = statement.inserted
            updates = [(key, new[key]) for key in columns]
            if incomplete:
                # MySQL evaluates assignments left-to-right: do not let an
                # incomplete row erase a better observation of this job.
                keep = or_(
                    table.c.cpu_seconds.is_not(None),
                    and_(
                        or_(table.c.fallback_runtime.is_not(None), table.c.allocated_cpus.is_not(None)),
                        new.fallback_runtime.is_(None), new.allocated_cpus.is_(None),
                        table.c.started_at == new.started_at, table.c.ended_at == new.ended_at,
                    ),
                )
                updates = [(key, case((keep, table.c[key]), else_=value)) for key, value in updates]
            session.execute(statement.on_duplicate_key_update(updates))
