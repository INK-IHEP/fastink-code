"""Tests for the core stack-jobs reader, cron buckets and v2 endpoint."""

import asyncio
import json
import time
from datetime import datetime, timedelta

import pytest
import pytz

from fastink.computing.crond import job_stack_cron
from fastink.computing.htc import job_stack
from fastink.routers.status import InkStatus


def test_bucket_keys_are_absolute_epoch_ranges():
    tz = pytz.timezone("Asia/Shanghai")
    now = datetime(2026, 10, 28, 12, 17, tzinfo=tz)

    buckets, start, end = job_stack_cron.create_buckets(now, tz, 24, 1800)

    assert len(buckets) == 48
    assert int(end.timestamp()) - int(start.timestamp()) == 24 * 3600
    first = list(buckets)[0]
    left, right = (int(part) for part in first.split(":"))
    assert right - left == 1800
    # chronologically ordered, oldest first
    assert int(list(buckets)[-1].split(":")[0]) > left


def test_bucket_keys_stay_on_the_epoch_grid_for_uneven_windows():
    """A window that is not a multiple of the bucket width must still count.

    Hand-built ``start:end`` keys were offset from the grid ``bucket_key()``
    floors to, so e.g. 8h/45min silently produced an all-zero chart.
    """
    tz = pytz.timezone("Asia/Shanghai")
    now = datetime(2026, 10, 28, 12, 17, tzinfo=tz)
    bucket_seconds = 45 * 60

    buckets, _, _ = job_stack_cron.create_buckets(now, tz, 8, bucket_seconds)

    assert buckets
    assert all(int(key.split(":")[0]) % bucket_seconds == 0 for key in buckets)
    assert job_stack_cron.bucket_key(now, tz, bucket_seconds) in buckets


def test_bucket_key_uses_site_timezone_but_returns_epoch():
    tz = pytz.timezone("Asia/Shanghai")
    naive_db_value = datetime(2026, 10, 28, 12, 17)

    key = job_stack_cron.bucket_key(naive_db_value, tz, 1800)
    left, right = (int(part) for part in key.split(":"))

    # 12:00-12:30 Asia/Shanghai == 04:00-04:30 UTC
    assert datetime.fromtimestamp(left, pytz.UTC).strftime("%H:%M") == "04:00"
    assert datetime.fromtimestamp(right, pytz.UTC).strftime("%H:%M") == "04:30"


def test_dst_ambiguous_time_uses_standard_time():
    tz = pytz.timezone("Europe/Berlin")
    # 2026-10-25 02:30 occurs twice; a naive DATETIME cannot encode the
    # fold, so the documented policy is standard time (+01:00).
    aware = job_stack_cron.to_aware(datetime(2026, 10, 25, 2, 30), tz)
    assert aware.utcoffset() == timedelta(hours=1)


def test_stack_config_reads_crond_section(monkeypatch):
    monkeypatch.setattr(
        job_stack_cron,
        "get_config",
        lambda *args, **kwargs: {
            "stack_jobs": {
                "timezone": "Asia/Shanghai",
                "window_hours": 6,
                "bucket_minutes": 15,
                "clusterid": "htcondor",
            }
        },
    )
    tz, window_hours, bucket_seconds, clusterid = job_stack_cron._stack_config()
    assert tz.zone == "Asia/Shanghai"
    assert window_hours == 6
    assert bucket_seconds == 900
    assert clusterid == "htcondor"


def test_concurrency_counts_job_across_buckets(monkeypatch):
    tz = pytz.timezone("Asia/Shanghai")
    now = datetime(2026, 10, 28, 19, 20, tzinfo=tz)
    rows = [
        {
            "jobid": 1,
            "job_start_time": datetime(2026, 10, 28, 18, 20),
            "job_end_time": datetime(2026, 10, 28, 19, 10),
        }
    ]

    class FakeCursor:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, sql, params):
            self.sql = sql
            self.params = params

        def fetchall(self):
            return rows

    class FakeConn:
        def cursor(self):
            return FakeCursor()

        def close(self):
            return None

    monkeypatch.setattr(job_stack_cron, "_get_mysql_conn", lambda: FakeConn())
    buckets = job_stack_cron.ink_omat_halfhour_concurrency_mysql_precise(
        "vscode", None, tz, 24, 1800, now
    )
    non_zero = {key: value for key, value in buckets.items() if value}
    # 18:20-19:10 crosses three 30-minute buckets; each counts the job.
    assert len(non_zero) == 3
    assert all(value == 1 for value in non_zero.values())


def test_concurrency_query_filters_by_clusterid(monkeypatch):
    tz = pytz.timezone("Asia/Shanghai")
    now = datetime(2026, 10, 28, 19, 20, tzinfo=tz)
    seen = {}

    class FakeCursor:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, sql, params):
            seen["sql"], seen["params"] = sql, params

        def fetchall(self):
            return []

    class FakeConn:
        def cursor(self):
            return FakeCursor()

        def close(self):
            return None

    monkeypatch.setattr(job_stack_cron, "_get_mysql_conn", lambda: FakeConn())
    job_stack_cron.ink_omat_halfhour_concurrency_mysql_precise(
        "vscode", "htcondor", tz, 24, 1800, now
    )
    assert "clusterid=%s" in seen["sql"]
    assert seen["params"][-1] == "htcondor"

    # Unset clusterid = all clusters: the clause must be absent, not empty.
    job_stack_cron.ink_omat_halfhour_concurrency_mysql_precise(
        "vscode", None, tz, 24, 1800, now
    )
    assert "clusterid" not in seen["sql"]
    assert len(seen["params"]) == 3


def test_stack_config_rejects_zero_window_hours(monkeypatch):
    # `int(value or default)` used to turn a configured 0 into the default
    # before the positive-value check could reject it.
    monkeypatch.setattr(
        job_stack_cron, "get_config", lambda *args, **kwargs: {"stack_jobs": {"window_hours": 0}}
    )
    with pytest.raises(ValueError):
        job_stack_cron._stack_config()


def test_stack_config_rejects_bad_timezone(monkeypatch):
    monkeypatch.setattr(
        job_stack_cron,
        "get_config",
        lambda *args, **kwargs: {"stack_jobs": {"timezone": "Not/AZone"}},
    )
    with pytest.raises(ValueError):
        job_stack_cron._stack_config()


class _FakePipeline:
    def __init__(self, redis):
        self.redis = redis

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    async def set(self, key, val):
        self.redis.written[key] = val

    async def execute(self):
        return [True] * len(self.redis.written)


class _WriteRedis:
    def __init__(self):
        self.written = {}

    def pipeline(self):
        return _FakePipeline(self)


def test_cron_writes_types_and_keeps_failed_one_untouched(monkeypatch):
    monkeypatch.setattr(job_stack_cron, "stack_jobtypes", lambda: ["vscode", "jupyter"])

    def fake_count(jobtype, *args):
        if jobtype == "jupyter":
            raise RuntimeError("db down")
        return {"100:200": 1}

    monkeypatch.setattr(
        job_stack_cron, "ink_omat_halfhour_concurrency_mysql_precise", fake_count
    )
    r = _WriteRedis()

    refreshed = asyncio.run(
        job_stack_cron.get_stack_job_info(r, pytz.UTC, 24, 1800, "htcondor")
    )

    assert refreshed == 1
    assert json.loads(r.written["vscode_list_new"]) == {"100:200": 1}
    # a failing type keeps its previous Redis value: no write, no exception text
    assert "jupyter_list_new" not in r.written


def test_cron_timeout_keeps_previous_values(monkeypatch):
    monkeypatch.setattr(job_stack_cron, "QUERY_TIMEOUT_SECONDS", 0)
    monkeypatch.setattr(job_stack_cron, "stack_jobtypes", lambda: ["vscode"])

    def slow(*args):
        time.sleep(0.2)
        return {"100:200": 1}

    monkeypatch.setattr(
        job_stack_cron, "ink_omat_halfhour_concurrency_mysql_precise", slow
    )
    r = _WriteRedis()

    assert asyncio.run(job_stack_cron.get_stack_job_info(r, pytz.UTC, 24, 1800, "")) == 0
    assert r.written == {}


class _FakeRedis:
    def __init__(self, values):
        self.values = values

    async def mget(self, *keys):
        return [self.values.get(key) for key in keys]

    async def aclose(self):
        return None


def test_reader_returns_per_jobtype_dict(monkeypatch):
    values = {
        "vscode_list_new": json.dumps({"1761609600:1761611400": 3}),
        "jupyter_list_new": "not-json",
    }
    monkeypatch.setattr(job_stack, "redis_connect", lambda: _FakeRedis(values))
    monkeypatch.setattr(job_stack, "stack_jobtypes", lambda: ["vscode", "jupyter"])

    data = asyncio.run(job_stack.get_job_stack_data())

    assert data["vscode"] == {"1761609600:1761611400": 3}
    assert data["jupyter"] == {}


def test_v2_stackjobs_uses_core_reader(monkeypatch):
    from fastink.routers.v2 import app_manager

    async def fake_reader():
        return {"vscode": {"1761609600:1761611400": 1}}

    monkeypatch.setattr(app_manager, "get_job_stack_data", fake_reader)
    response = asyncio.run(app_manager.get_stack_jobs_info())

    assert response["status"] == InkStatus.SUCCESS
    assert response["data"] == {"vscode": {"1761609600:1761611400": 1}}


def test_v2_stackjobs_error_hides_internal_details(monkeypatch):
    from fastink.routers.v2 import app_manager

    async def boom():
        raise RuntimeError("Error 111 connecting to fastink-redis:6379")

    monkeypatch.setattr(app_manager, "get_job_stack_data", boom)
    response = asyncio.run(app_manager.get_stack_jobs_info())

    assert response["status"] == InkStatus.MONITOR_QUERY_FAILED
    assert "fastink-redis" not in response["msg"]
    assert "111" not in response["msg"]


def test_v2_statistics_without_app_plugins_is_empty_success(monkeypatch):
    from fastink.routers.v2 import app_manager

    monkeypatch.setattr(app_manager, "get_config", lambda *args, **kwargs: "")
    response = asyncio.run(
        app_manager.get_job_sta(
            username="alice", token="t", cluster_id=None, query_type=None
        )
    )

    assert response["status"] == InkStatus.SUCCESS
    assert response["data"] is None
