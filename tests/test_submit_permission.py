"""JobApp.submit_permission gates submission on every scheduler path."""

import asyncio
import types

import pytest

from fastink.computing.tools.common import utils


class _FakeApp:
    name = "demo"
    submit_permission = "demo"
    request_defaults = {}


def _deny(monkeypatch):
    monkeypatch.setattr(
        "fastink.computing.apps.registry.try_get", lambda name: _FakeApp()
    )
    monkeypatch.setattr(
        "fastink.auth.permission.check_user_permission", lambda username, perm: False
    )


def test_open_job_types_skip_the_check(monkeypatch):
    called = []
    monkeypatch.setattr(
        "fastink.auth.permission.check_user_permission",
        lambda *a: called.append(a) or True,
    )
    utils.require_submit_permission(types.SimpleNamespace(name="x", submit_permission=None), "alice")
    utils.require_submit_permission(None, "alice")      # unknown job type stays open
    assert called == []


def test_a_missing_permission_blocks_submission(monkeypatch):
    monkeypatch.setattr(
        "fastink.auth.permission.check_user_permission",
        lambda username, permission: False,
    )
    with pytest.raises(PermissionError) as exc:
        utils.require_submit_permission(_FakeApp(), "alice")
    assert "permission 'demo'" in str(exc.value)


def test_a_broken_permission_lookup_fails_closed(monkeypatch):
    def boom(username, permission):
        raise RuntimeError("permission row is missing")

    monkeypatch.setattr("fastink.auth.permission.check_user_permission", boom)
    with pytest.raises(PermissionError) as exc:
        utils.require_submit_permission(_FakeApp(), "alice")
    assert "permission 'demo'" in str(exc.value)


def test_condor_async_submit_is_refused_before_any_io(monkeypatch):
    _deny(monkeypatch)
    with pytest.raises(PermissionError) as exc:
        asyncio.run(utils.generate_condor_submit("alice", 1, 100, "demo", "/nonexistent"))
    assert "permission 'demo'" in str(exc.value)


def test_condor_sync_submit_is_refused_on_the_script_branch(monkeypatch):
    """`job_script`/`script_path` never touch the registry: the gate must be first."""
    _deny(monkeypatch)
    with pytest.raises(PermissionError) as exc:
        asyncio.run(
            utils.generate_condor_sync_submit(
                "alice", 1, 100, "/nonexistent", "demo", job_script="#!/bin/sh\ntrue\n"
            )
        )
    assert "permission 'demo'" in str(exc.value)


def test_slurm_submit_is_refused(monkeypatch):
    from fastink.computing.adapter.hpcadapter import HPC_Scheduler

    scheduler = object.__new__(HPC_Scheduler)   # no uid/pwd lookup needed
    scheduler.USERNAME = "alice"
    _deny(monkeypatch)
    with pytest.raises(PermissionError) as exc:
        asyncio.run(
            scheduler._gen_slurm_submit_cmd(
                cpu=1, mem=100, jobname="j", jobtype="demo",
                jobdir="/nonexistent", partition=None, account=None, qos=None,
            )
        )
    assert "permission 'demo'" in str(exc.value)


def test_async_submission_is_refused_at_the_api_entry(monkeypatch):
    """Async only enqueues; the denial must happen before the 202."""
    from fastink.computing.adapter.baseadapter import SchedulerBase

    class _Adapter(SchedulerBase):
        async def submit_job_sync(self, job_data):
            raise AssertionError("sync path must not run")

        async def submit_job_async(self, job_data):
            raise AssertionError("async path must not run")

        async def query_job(self, job_type=None):
            raise AssertionError("query must not run")

        async def cancel_job(self, *args, **kwargs):
            raise AssertionError("cancel must not run")

    adapter = object.__new__(_Adapter)
    adapter.USERNAME = "alice"
    _deny(monkeypatch)
    job = types.SimpleNamespace(job_type="demo", submit_mode="async")
    with pytest.raises(PermissionError) as exc:
        asyncio.run(adapter.submit_job(job))
    assert "permission 'demo'" in str(exc.value)


def test_a_granted_user_passes_the_entry(monkeypatch):
    """Guard against the opposite regression: an always-deny gate."""
    from fastink.computing.adapter.baseadapter import SchedulerBase

    seen = []

    class _Adapter(SchedulerBase):
        async def submit_job_sync(self, job_data):
            seen.append("sync")
            return {"job_id": "1"}

        async def submit_job_async(self, job_data):
            seen.append("async")
            return {"submit_uuid": "u"}

        async def query_job(self, job_type=None):
            return {}

        async def cancel_job(self, *args, **kwargs):
            return {}

    adapter = object.__new__(_Adapter)
    adapter.USERNAME = "alice"
    monkeypatch.setattr(
        "fastink.computing.apps.registry.try_get", lambda name: _FakeApp()
    )
    monkeypatch.setattr(
        "fastink.auth.permission.check_user_permission", lambda username, perm: True
    )
    from fastink.computing.cluster.cluster import SubmitMode

    job = types.SimpleNamespace(job_type="demo", submit_mode=SubmitMode.ASYNC)
    asyncio.run(adapter.submit_job(job))
    assert seen == ["async"]


def test_v2_create_job_maps_a_denial_to_the_permission_status(monkeypatch):
    from fastink.routers.v2 import compute_resources as cr

    class _Adapter:
        async def submit_job(self, jobclass):
            raise PermissionError("permission 'demo' is required")

    class _Job:
        cluster_id = "htcondor"
        submit_mode = "async"

    monkeypatch.setattr(cr, "get_scheduler", lambda cluster, username: _Adapter())
    result = asyncio.run(cr.create_normal_job(username="alice", jobclass=_Job()))
    assert result["status"] == cr.InkStatus.PERMMISSION_DENIED
    assert "permission 'demo'" in result["msg"]


def _with_path_call(cr, monkeypatch, granted):
    class _Req:
        async def json(self):
            return {}

    class _Adapter:
        async def submit_job(self, jobclass):
            raise AssertionError("with-path goes through hpc_create_jobs")

    async def _create(**kwargs):
        return ("42", "demo", "/nonexistent")

    monkeypatch.setattr(cr, "change_username_to_uid", lambda name: 1000)
    monkeypatch.setattr(cr.hpc_create_jobs, "JobCreateRequestWithPath", lambda **kw: object())
    monkeypatch.setattr(cr.hpc_create_jobs, "create_job_with_path", _create)
    monkeypatch.setattr("fastink.computing.apps.registry.try_get", lambda name: _FakeApp())
    monkeypatch.setattr(
        "fastink.auth.permission.check_user_permission", lambda username, perm: granted
    )
    return asyncio.run(
        cr.create_job_with_path(
            req=_Req(), username="alice", token="t", job_type="demo", cluster_id="slurm"
        )
    )


def test_create_job_with_path_is_gated(monkeypatch):
    from fastink.routers.v2 import compute_resources as cr

    result = _with_path_call(cr, monkeypatch, granted=False)
    assert result["status"] == cr.InkStatus.PERMMISSION_DENIED
    assert "permission 'demo'" in result["msg"]


def test_create_job_with_path_allows_a_granted_user(monkeypatch):
    from fastink.routers.v2 import compute_resources as cr

    result = _with_path_call(cr, monkeypatch, granted=True)
    assert result["status"] == cr.InkStatus.SUCCESS
