import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from fastink.computing import job_usage
from fastink.computing.crond import job_usage_cron
from fastink.computing.hpc.v2 import hpc_job_types
from fastink.database.sqla.models import CompletedJobUsage
from fastink.routers.status import InkStatus
from fastink.routers.v2 import compute_resources
from tools.migrate_job_usage_runtime import migrate


TZ = ZoneInfo("Asia/Shanghai")
START = int(datetime(2026, 1, 1, tzinfo=TZ).timestamp())
NOW = START + 10000


@pytest.fixture
def jobtypes(monkeypatch):
    config = {"compile": {"htc": {"RequestCpus": 10}, "slurm": {"cpu": 3, "ntasks": 2}}}
    monkeypatch.setattr(job_usage, "get_config", lambda section, **kw: {"jobtype": config}[section])
    monkeypatch.setattr(hpc_job_types, "get_config", job_usage.get_config)
    return config


def summarize(*jobs):
    return job_usage._summarize(
        jobs, 2026, datetime.fromtimestamp(START, TZ), datetime.fromtimestamp(NOW, TZ), [],
    )


def condor_ad(**overrides):
    return {
        "Owner": "alice",
        "ClusterId": 123,
        "ProcId": 0,
        "QDate": START - 3600,
        "JobStartDate": START - 1800,
        "JobCurrentStartDate": START - 1800,
        "EnteredCurrentStatus": START + 1800,
        "JobStatus": 4,
        "HepJob_JobType": "compile",
        "CpusProvisioned": 10,
        "RemoteWallClockTime": 3600.0,
        "CumulativeSuspensionTime": 0,
        "NumJobStarts": 1,
        **overrides,
    }


@pytest.mark.parametrize(
    ("fields", "history", "expected"),
    [
        ({}, True, 18000),
        ({"RemoteWallClockTime": 3500}, True, None),
        ({"NumJobStarts": 2}, True, None),
        ({"CpusProvisioned": None, "RequestCpus": 10}, True, None),
        ({"JobStatus": 2, "RemoteWallClockTime": 0}, False, 100000),
        ({"JobStatus": 2, "RemoteWallClockTime": 0, "CumulativeSuspensionTime": 10}, False, None),
        ({"JobStatus": 5}, False, None),
    ],
)
def test_condor_usage_clips_year_and_requires_known_allocation(fields, history, expected):
    usage = job_usage._condor_usage(condor_ad(**fields), START, NOW, history=history)
    assert usage.cpu_seconds == expected


def test_archive_persists_unclipped_duration_for_future_reports(monkeypatch):
    monkeypatch.setattr(job_usage_cron, "change_username_to_uid", lambda username: 5001)
    row, = job_usage_cron._archive_rows([condor_ad()], "schedd", START, NOW)
    assert row["cpu_seconds"] == 36000
    assert row["uid"] == 5001
    assert job_usage._archived_usage(row, START, NOW).cpu_seconds == 18000


def test_condor_keeps_history_when_queue_unavailable(monkeypatch):
    async def query(command, *args):
        if command == "condor_q":
            raise TimeoutError
        return [condor_ad(), condor_ad(Owner="bob", ClusterId=456)]

    monkeypatch.setattr(job_usage, "_query_condor", query)
    jobs, unavailable = asyncio.run(job_usage._condor_jobs("alice", "schedd", "pool", START, NOW))
    assert unavailable
    assert list(jobs) == [("123", 0, START - 3600)]
    assert jobs[("123", 0, START - 3600)].cpu_seconds == 18000


def test_completion_between_queries_uses_live_allocation_and_final_runtime(jobtypes, monkeypatch):
    async def query(command, *args):
        if command == "condor_q":
            return [condor_ad(JobStatus=2, CpusProvisioned=4, RemoteWallClockTime=0)]
        return [condor_ad(CpusProvisioned=None, HepJob_JobType=None)]

    monkeypatch.setattr(job_usage, "_query_condor", query)
    jobs, _ = asyncio.run(job_usage._condor_jobs("alice", "schedd", "pool", START, NOW))
    merged = job_usage._reconcile([], [("htcondor", job) for job in jobs.values()], TZ, START, NOW)
    result = summarize(*merged)
    assert result["job_count"] == 1
    assert result["jobs_by_type"] == {"compile": 1}
    assert result["cpu_core_hours"] == 2
    assert result["cpu_hours_fallback_jobs"] == 0


def test_reconcile_keeps_recycled_ids_and_does_not_count_one_job_twice(jobtypes):
    def local(epoch):
        return datetime.fromtimestamp(epoch, TZ).replace(tzinfo=None)

    old = job_usage.Usage("123", "compile", START + 1, START + 12, 110, submitted_at=START)
    new = job_usage.Usage("123", "vscode", START + 300, START + 400, 100, submitted_at=START + 250)
    row = SimpleNamespace(
        clusterid="htcondor",
        jobid=123,
        job_type="vscode",
        job_start_time=local(new.started_at),
        job_end_time=local(new.ended_at),
        created_at=datetime.fromtimestamp(new.submitted_at, timezone.utc).replace(tzinfo=None),
        owner_confirmed=True,
        account_created_at=None,
    )
    missing = SimpleNamespace(**{
        **vars(row), "jobid": 456, "job_type": "jupyter",
        "job_start_time": local(START + 10), "job_end_time": local(START + 15),
    })
    old_owner = SimpleNamespace(**{
        **vars(missing), "jobid": 789, "owner_confirmed": False,
        "account_created_at": datetime.fromtimestamp(START + 100, timezone.utc).replace(tzinfo=None),
    })
    jobs = job_usage._reconcile(
        [row, missing, old_owner], [("htcondor", old), ("htcondor", new)], TZ, START, NOW,
    )
    result = job_usage._summarize(jobs, 2026, local(START), local(NOW), [])
    assert result["job_count"] == 3
    assert result["jobs_by_type"] == {"compile": 1, "jupyter": 1, "vscode": 1}
    assert result["cpu_core_hours"] == 0.0597
    assert result["cpu_hours_covered_jobs"] == 3
    assert result["cpu_hours_fallback_jobs"] == 1
    assert result["cpu_hours_missing_jobs"] == 0


@pytest.mark.parametrize("configured,expected", [
    (15, 7.5), ("4", 2), (None, 0.5), (0, 0.5), (-1, 0.5),
    (False, 0.5), ("bad", 0.5), (2.5, 0.5),
])
def test_missing_condor_cpus_uses_current_config_for_in_year_runtime(jobtypes, configured, expected):
    jobtypes["compile"]["htc"]["RequestCpus"] = configured
    ad = condor_ad(CpusProvisioned=None, RequestCpus=99)
    job = job_usage._condor_usage(ad, START, NOW, history=True)
    result = summarize(job)
    assert result["cpu_core_hours"] == expected
    assert result["cpu_hours_fallback_jobs"] == 1
    assert result["cpu_hours_missing_jobs"] == 0


def test_condor_only_prices_reliable_runtime(jobtypes):
    def job(history=True, **fields):
        return job_usage._condor_usage(condor_ad(**fields), START, NOW, history=history)

    actual = job(CpusProvisioned=4.0)
    running = job(False, JobStatus=2, CpusProvisioned=0, RemoteWallClockTime=0)
    suspended = job(False, JobStatus=2, CpusProvisioned=None, RemoteWallClockTime=0,
                    CumulativeSuspensionTime=10)
    uncertain = job(CpusProvisioned=None, RemoteWallClockTime=3500)
    missing = job(CpusProvisioned=None, RemoteWallClockTime=None)
    result = summarize(actual, running, suspended, uncertain, missing, job(NumJobStarts=2))
    assert result["cpu_core_hours"] == round(2 + 10000 * 10 / 3600, 4)
    assert result["cpu_hours_covered_jobs"] == 2
    assert result["cpu_hours_fallback_jobs"] == 1
    assert result["cpu_hours_missing_jobs"] == 4
    assert summarize(suspended, uncertain, missing)["cpu_core_hours"] is None


def test_archive_retains_runtime_without_freezing_default_cpus(jobtypes, monkeypatch):
    monkeypatch.setattr(job_usage_cron, "change_username_to_uid", lambda username: 5001)
    ad = condor_ad(CpusProvisioned=None, JobStartDate=START + 10, RemoteWallClockTime=900)
    row, = job_usage_cron._archive_rows([ad], "schedd", START + 100, NOW)
    assert row["cpu_seconds"] is None
    job = job_usage._archived_usage(row, START, NOW)
    assert summarize(job)["cpu_core_hours"] == 2.5
    jobtypes["compile"]["htc"]["RequestCpus"] = 4
    assert summarize(job)["cpu_core_hours"] == 1
    assert summarize(job_usage._archived_usage(row, START + 200, NOW))["cpu_core_hours"] is None


@pytest.mark.parametrize("fields", [
    {"RemoteWallClockTime": 3599.6},
    {"JobStartDate": START + 1740, "RemoteWallClockTime": 3600},
])
def test_invalid_or_non_continuous_runtime_is_not_invented_by_archive(jobtypes, monkeypatch, fields):
    monkeypatch.setattr(job_usage_cron, "change_username_to_uid", lambda username: 5001)
    ad = condor_ad(CpusProvisioned=None, **fields)
    row, = job_usage_cron._archive_rows([ad], "schedd", START, NOW)
    live = job_usage._condor_usage(ad, START, NOW, history=True)
    archived = job_usage._archived_usage(row, START, NOW)
    for job in (live, archived):
        assert summarize(job)["cpu_hours_missing_jobs"] == 1


def test_existing_archive_migration_preserves_rows_and_is_repeatable():
    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE completed_job_usage (cpu_seconds BIGINT)"))
        conn.execute(text("INSERT INTO completed_job_usage VALUES (123), (NULL)"))
    migrate(engine)
    migrate(engine)
    with engine.connect() as conn:
        rows = conn.execute(text("SELECT cpu_seconds, fallback_runtime, allocated_cpus FROM completed_job_usage"))
        assert rows.all() == [(123, None, None), (None, None, None)]


@pytest.mark.parametrize("reverse", [True, False])
@pytest.mark.parametrize("runtime", [3600, 0])
def test_partial_archive_observations_merge_only_for_same_interval(reverse, runtime, monkeypatch):
    monkeypatch.setattr(job_usage_cron, "change_username_to_uid", lambda username: 5001)
    observations = [
        condor_ad(CpusProvisioned=None, JobStartDate=START, RemoteWallClockTime=runtime,
                  EnteredCurrentStatus=START + 3600),
        condor_ad(CpusProvisioned=4, JobStartDate=START, RemoteWallClockTime=None,
                  EnteredCurrentStatus=START + 3600),
    ]
    if reverse:
        observations.reverse()
    previous, current = job_usage_cron._archive_rows(observations, "schedd", START, NOW)
    previous.pop("incomplete")
    other = dict(current, started_at=current["started_at"] + 1)
    engine = create_engine("sqlite://")
    table = CompletedJobUsage.__table__
    table.create(engine)
    with Session(engine) as session:
        session.execute(table.insert(), [previous])
        job_usage.usage_db._combine_observations([current, other], session)
    assert current["cpu_seconds"] == runtime * 4
    assert current["allocated_cpus"] == 4
    assert current["continuous_cpus"] == (4 if runtime == 3600 else None)
    assert current["fallback_runtime"] is None
    assert not current["incomplete"]
    assert other["cpu_seconds"] is None and other["incomplete"]


def test_db_only_requires_complete_interval_and_clips_to_year(jobtypes):
    def row(jobid, end):
        return SimpleNamespace(
            clusterid="htcondor", jobid=jobid, job_type="compile", owner_confirmed=True,
            job_start_time=datetime.fromtimestamp(START - 100, TZ).replace(tzinfo=None),
            job_end_time=datetime.fromtimestamp(end, TZ).replace(tzinfo=None) if end else None,
            created_at=datetime.fromtimestamp(START - 200, timezone.utc).replace(tzinfo=None),
            account_created_at=None,
        )

    records = [row(1, START + 3600), row(2, None), row(3, START)]
    assert summarize(*job_usage._reconcile(records, [], TZ, START, NOW))["cpu_core_hours"] == 10
    records[1].job_start_time = datetime.fromtimestamp(START + 1, TZ).replace(tzinfo=None)
    result = summarize(*job_usage._reconcile(records, [], TZ, START, NOW))
    assert result["job_count"] == 2
    assert result["cpu_hours_fallback_jobs"] == result["cpu_hours_missing_jobs"] == 1


def test_slurm_uses_only_its_own_defaults_and_rejects_conflict(jobtypes, monkeypatch):
    async def query(*args):
        return (
            b"42|alice|5001|compile||2025-12-31T22:00:00|2025-12-31T23:50:00|2026-01-01T00:10:00|0|1200||0|COMPLETED\n"
            b"43|alice|5001|compile||2026-01-01T00:00:00|2026-01-01T00:01:00|2026-01-01T00:11:00|60|600|2|0|COMPLETED\n"
        )

    monkeypatch.setattr(job_usage, "sub_command", query)
    monkeypatch.setattr(job_usage, "normalize_hpc_job_type", lambda key, comment: key)
    jobs = asyncio.run(job_usage._slurm_jobs("alice", 5001, TZ, START, NOW))
    result = summarize(*jobs)
    assert result["cpu_core_hours"] == 1
    assert result["cpu_hours_fallback_jobs"] == result["cpu_hours_missing_jobs"] == 1
    del jobtypes["compile"]["slurm"]
    assert summarize(*jobs)["cpu_core_hours"] == 0.1667


def test_slurm_live_elapsed_is_capped_at_report_time(jobtypes, monkeypatch):
    async def query(*args):
        return (
            b"42|alice|5001|compile||2026-01-01T00:00:00|2026-01-01T00:01:00|Unknown|2404|601|4|0|RUNNING\n"
            b"43|alice|5001|compile||2026-01-01T00:00:00|2026-01-01T00:01:00|Unknown|0|601|0|0|RUNNING\n"
        )

    monkeypatch.setattr(job_usage, "sub_command", query)
    monkeypatch.setattr(job_usage, "normalize_hpc_job_type", lambda key, comment: key)
    actual, fallback = asyncio.run(job_usage._slurm_jobs("alice", 5001, TZ, START, START + 660))
    assert actual.cpu_seconds == 2400
    assert fallback.fallback_runtime == 600


@pytest.mark.parametrize("start", ["None", "2026-01-01T00:11:00"])
def test_cancelled_slurm_job_suppresses_legacy_queue_times(jobtypes, monkeypatch, start):
    async def query(*args):
        return (
            f"42|alice|5001|compile||2026-01-01T00:01:00|{start}|2026-01-01T00:11:00|0|0|0|0|CANCELLED\n"
        ).encode()

    row = SimpleNamespace(
        clusterid="slurm", jobid=42, job_type="compile", owner_confirmed=True,
        job_start_time=datetime(2026, 1, 1, 0, 1), job_end_time=datetime(2026, 1, 1, 0, 11),
        created_at=datetime.fromtimestamp(START + 60, timezone.utc).replace(tzinfo=None),
        account_created_at=None,
    )
    monkeypatch.setattr(job_usage, "sub_command", query)
    job, = asyncio.run(job_usage._slurm_jobs("alice", 5001, TZ, START, NOW))
    result = summarize(*job_usage._reconcile([row], [("slurm", job)], TZ, START, NOW))
    assert result["job_count"] == result["cpu_hours_fallback_jobs"] == result["cpu_core_hours"] == 0


def test_never_started_terminal_record_suppresses_legacy_qdate(monkeypatch):
    ad = condor_ad(
        QDate=START + 100, JobStartDate=None, JobStatus=3,
        NumJobStarts=0, RemoteWallClockTime=0,
    )
    monkeypatch.setattr(job_usage_cron, "change_username_to_uid", lambda username: 5001)
    archive, = job_usage_cron._archive_rows([ad], "schedd", START, NOW)
    job = job_usage._archived_usage(archive, START, NOW)
    assert not job.ran
    row = SimpleNamespace(
        clusterid="htcondor", jobid=123, job_type="compile",
        job_start_time=datetime.fromtimestamp(job.submitted_at, TZ).replace(tzinfo=None),
        job_end_time=datetime.fromtimestamp(job.ended_at, TZ).replace(tzinfo=None),
        created_at=datetime.fromtimestamp(job.submitted_at, timezone.utc).replace(tzinfo=None),
        owner_confirmed=True,
        account_created_at=None,
    )
    jobs = job_usage._reconcile([row], [("htcondor", job)], TZ, START, NOW)
    result = job_usage._summarize(jobs, 2026, datetime.fromtimestamp(START, TZ), datetime.fromtimestamp(NOW, TZ), [])
    assert result["job_count"] == 0
    assert result["cpu_core_hours"] == 0


def test_slurm_clips_cpu_seconds_and_preserves_actual_start(monkeypatch):
    async def query(command, *args):
        assert "--uid 5001" in command
        return (
            b"42|alice|5001|vscode|notes|with delimiter|2025-12-31T22:00:00|2025-12-31T23:50:00|2026-01-01T00:10:00|4800|1200|4|0|COMPLETED\n"
            b"43|bob|5001|vscode||2025-12-31T22:00:00|2026-01-01T00:00:00|2026-01-01T00:10:00|2400|600|4|0|COMPLETED\n"
            b"44|alice|5001|vscode||2025-12-31T22:00:00|None|None|0|0|0|0|PENDING\n"
        )

    monkeypatch.setattr(job_usage, "sub_command", query)
    monkeypatch.setattr(job_usage, "normalize_hpc_job_type", lambda key, comment: key)
    job, = asyncio.run(job_usage._slurm_jobs("alice", 5001, TZ, START, NOW))
    assert job.jobid == "42"
    assert job.cpu_seconds == 2400
    assert job.started_at == START - 600


def test_slurm_requeue_counts_one_job_with_uncertain_cpu_time(monkeypatch):
    async def query(*args):
        return (
            b"42|alice|5001|vscode||2026-01-01T00:00:00|2026-01-01T00:01:00|2026-01-01T00:02:00|240|60|4|0|PREEMPTED\n"
            b"42|alice|5001|vscode||2026-01-01T00:02:00|2026-01-01T00:03:00|2026-01-01T00:04:00|480|60|8|1|COMPLETED\n"
            b"43|alice|5001|vscode||2025-12-31T22:00:00|2025-12-31T23:59:00|2026-01-01T00:00:00|240|60|4|0|COMPLETED\n"
        )

    monkeypatch.setattr(job_usage, "sub_command", query)
    monkeypatch.setattr(job_usage, "normalize_hpc_job_type", lambda key, comment: key)
    job, = asyncio.run(job_usage._slurm_jobs("alice", 5001, TZ, START, NOW))
    assert (job.jobid, job.started_at, job.cpu_seconds) == ("42", START + 60, None)
    assert job.attempt_starts == (START + 180,)
    recorded = SimpleNamespace(
        clusterid="slurm", jobid=42, job_type="vscode", owner_confirmed=True, account_created_at=None,
        job_start_time=datetime.fromtimestamp(START + 180, TZ).replace(tzinfo=None),
        job_end_time=datetime.fromtimestamp(START + 240, TZ).replace(tzinfo=None),
        created_at=datetime.fromtimestamp(START + 1000, timezone.utc).replace(tzinfo=None),
    )
    assert list(job_usage._reconcile([recorded], [("slurm", job)], TZ, START, NOW)) == [job]


def test_archive_bisects_bounded_history_in_chronological_order(monkeypatch):
    class FixedTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls.fromtimestamp(START + 3, tz)

    monkeypatch.setattr(job_usage_cron, "datetime", FixedTime)
    monkeypatch.setattr(job_usage_cron, "_configured_clusters", lambda: {"htcondor"})
    monkeypatch.setattr(job_usage_cron, "_report_timezone", lambda: TZ)
    monkeypatch.setattr(job_usage_cron, "_condor_hosts", lambda: ("schedd", "pool"))
    monkeypatch.setattr(job_usage_cron, "change_username_to_uid", lambda _: 5001)
    monkeypatch.setattr(job_usage_cron.usage_db, "latest_completion", lambda _: None)
    saved = []
    monkeypatch.setattr(job_usage_cron.usage_db, "record_completed_jobs", saved.extend)

    async def query(command, schedd, pool, constraint):
        if f">= {START} &&" in constraint and f"< {START + 4} " in constraint:
            raise job_usage.AccountingLimitExceeded
        if f">= {START} &&" in constraint:
            return [condor_ad(EnteredCurrentStatus=START + 1, RemoteWallClockTime=1801)]
        return [condor_ad(ClusterId=124, EnteredCurrentStatus=START + 2, RemoteWallClockTime=1802)]

    monkeypatch.setattr(job_usage_cron, "_query_condor", query)
    asyncio.run(job_usage_cron.archive_completed_jobs())
    assert [row["jobid"] for row in saved] == [123, 124]


def test_usage_route_uses_authenticated_identity(monkeypatch):
    async def summary(username):
        assert username == "alice"
        return {"cpu_core_hours": 2}

    monkeypatch.setattr(compute_resources, "get_annual_job_usage", summary)
    monkeypatch.setattr(compute_resources.headers, "validate_token", lambda username, token: False)
    app = FastAPI()
    app.include_router(compute_resources.router, prefix="/api/v2/cr")

    @app.middleware("http")
    async def authenticate(request: Request, call_next):
        if request.headers.get("ink-token") == "valid":
            request.state.principal = SimpleNamespace(username="alice", issuer="legacy")
        return await call_next(request)

    client = TestClient(app)
    response = client.get("/api/v2/cr/get_job_usage", headers={"Ink-Username": "bob"})
    assert response.json()["status"] == InkStatus.TOKEN_INVALID
    response = client.get(
        "/api/v2/cr/get_job_usage?username=bob",
        headers={"Ink-Username": "bob", "Ink-Token": "valid"},
    )
    assert response.json() == {"status": InkStatus.SUCCESS, "msg": "Request Success", "data": {"cpu_core_hours": 2}}


@pytest.mark.parametrize("runtime", [None, 3600])
def test_usage_route_prioritizes_actuals_and_resolves_type_before_pricing(jobtypes, monkeypatch, runtime):
    class FixedTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls.fromtimestamp(NOW, tz)

    monkeypatch.setattr(job_usage, "datetime", FixedTime)
    monkeypatch.setattr(job_usage, "_report_timezone", lambda: TZ)
    monkeypatch.setattr(job_usage, "_configured_clusters", lambda: {"htcondor", "slurm"})
    monkeypatch.setattr(job_usage, "_condor_hosts", lambda: ("schedd", "pool"))
    monkeypatch.setattr(job_usage, "change_username_to_uid", lambda _: 5001)
    monkeypatch.setattr(job_usage_cron, "change_username_to_uid", lambda _: 5001)
    archive = job_usage_cron._archive_rows([
        condor_ad(CpusProvisioned=4),
        condor_ad(ClusterId=126, CpusProvisioned=4),
        condor_ad(ClusterId=127, CpusProvisioned=None),
        condor_ad(ClusterId=128, CpusProvisioned=None),
        condor_ad(ClusterId=129, CpusProvisioned=None),
        condor_ad(ClusterId=130, CpusProvisioned=4, RemoteWallClockTime=None),
    ], "schedd", START, NOW)
    monkeypatch.setattr(job_usage.usage_db, "get_completed_jobs", lambda *args: archive)
    row = SimpleNamespace(
        clusterid="htcondor", jobid=124, job_type="compile", owner_confirmed=True,
        job_start_time=datetime.fromtimestamp(START - 1800, TZ).replace(tzinfo=None),
        job_end_time=datetime.fromtimestamp(START + 1800, TZ).replace(tzinfo=None),
        created_at=datetime.fromtimestamp(START - 3600, timezone.utc).replace(tzinfo=None),
        account_created_at=None,
    )
    monkeypatch.setattr(job_usage.usage_db, "get_recorded_jobs", lambda *args: [row])

    async def query(command, *args):
        if command == "condor_q":
            return []
        return [
            condor_ad(CpusProvisioned=None, RemoteWallClockTime=runtime),
            condor_ad(ClusterId=124, HepJob_JobType=None, CpusProvisioned=None),
            condor_ad(ClusterId=125, HepJob_JobType="other", CpusProvisioned=None),
            condor_ad(ClusterId=126, NumJobStarts=2),
            condor_ad(ClusterId=127, CpusProvisioned=None, RemoteWallClockTime=None),
            condor_ad(ClusterId=128, HepJob_JobType=None, CpusProvisioned=None),
            condor_ad(ClusterId=129, CpusProvisioned=4, RemoteWallClockTime=None),
            condor_ad(ClusterId=130, CpusProvisioned=None),
        ]

    async def slurm(*args):
        return b"123|alice|5001|compile||2026-01-01T00:00:00|2026-01-01T00:01:00|2026-01-01T00:11:00|0|600||0|COMPLETED\n"

    monkeypatch.setattr(job_usage, "sub_command", slurm)
    monkeypatch.setattr(job_usage, "_query_condor", query)
    app = FastAPI()
    app.include_router(compute_resources.router, prefix="/api/v2/cr")

    @app.middleware("http")
    async def authenticate(request: Request, call_next):
        request.state.principal = SimpleNamespace(username="alice", issuer="legacy")
        return await call_next(request)

    response = TestClient(app).get("/api/v2/cr/get_job_usage").json()
    assert response["status"] == InkStatus.SUCCESS
    data = response["data"]
    assert data["unavailable_clusters"] == []
    assert data["job_count"] == 9
    assert data["jobs_by_type"] == {"compile": 8, "other": 1}
    # Condor: half an hour three times at 4 actual, three at 10 configured and one
    # at 1 default. Slurm: 10 minutes at 6 configured on the same job ID.
    assert data["cpu_core_hours"] == 22.5
    assert data["cpu_hours_covered_jobs"] == 8
    assert data["cpu_hours_fallback_jobs"] == 5
    assert data["cpu_hours_missing_jobs"] == 1
