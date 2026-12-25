import asyncio
from unittest.mock import AsyncMock, Mock

import pytest

from fastink.computing.adapter import baseadapter, hpcadapter, htcadapter


class JobQueryRedis:
    def __init__(self, jobs):
        self.jobs = jobs

    async def smembers(self, key):
        return [job["jobId"] for job in self.jobs]

    def pipeline(self, transaction):
        return self

    def hgetall(self, key):
        pass

    async def execute(self):
        return self.jobs

    async def exists(self, key):
        return False

    async def get(self, key):
        return None

    async def lrange(self, key, start, stop):
        return []


@pytest.mark.parametrize("cluster", ["htcondor", "slurm"])
def test_job_query_reads_only_stdout_and_only_for_running_apps_waiting_for_connection(
    monkeypatch, cluster,
):
    passive_type = "batch" if cluster == "htcondor" else "common"
    running = "2" if cluster == "htcondor" else "RUNNING"
    waiting = "1" if cluster == "htcondor" else "PENDING"
    stopped = "5" if cluster == "htcondor" else "CONFIGURING"
    jobs = [
        ("101", passive_type, running),
        ("102", "vscode", running),
        ("103", "jupyter", running),
        ("104", "openchamber", waiting),
        ("105", "vscode", stopped),
        ("106", "openchamber", running),
        ("108", passive_type, running),
        ("109", "jupyter", running),
    ]
    if cluster == "slurm":
        jobs.append(("107", "jupyter", "SUSPENDED"))
    start_time = "2026-12-22 10:00:00"
    records = {
        job_id: {"job_type": job_type, "job_status": "QUEUEING", "job_start_time": None}
        for job_id, job_type, _ in jobs
    }
    # Missing fields make it observable if a passive or nonrunning job tries
    # to use connection data. The ready app needs only the cached flag.
    records["102"]["connect_sign"] = "True"
    records["103"].update(
        connect_sign="False",
        outpath="/jobs/%j.out" if cluster == "slurm" else "/jobs/103.out",
        errpath="/jobs/103.err",
    )
    records["106"].update(connect_sign="False", outpath="/jobs/106.out")
    records["106"]["job_start_time"] = start_time
    records["108"]["job_type"] = "jupyter"
    records["109"]["job_type"] = passive_type
    if cluster == "htcondor":
        adapter = htcadapter
        scheduler = adapter.HTC_Scheduler.__new__(adapter.HTC_Scheduler)
        redis = JobQueryRedis([
            {
                "jobId": job_id, "jobType": job_type, "jobStatus": state,
                "jobStartTime": start_time if state == running else "undefined",
            }
            for job_id, job_type, state in jobs
        ])
    else:
        adapter = hpcadapter
        scheduler = adapter.HPC_Scheduler.__new__(adapter.HPC_Scheduler)
        monkeypatch.setattr(scheduler, "_get_interactive_job_types", lambda: ["vscode", "jupyter", "openchamber"])
        redis = JobQueryRedis([])
        sacct_output = "\n".join(
            f"{job_id}|cpu|{state}|00:00|1|node1|{job_type}|{start_time}|"
            f"{start_time.replace(' ', 'T')}|Unknown|/jobs|24:00:00|sbatch job.sh"
            for job_id, job_type, state in jobs
        )
        monkeypatch.setattr(adapter, "sub_command", AsyncMock(return_value=sacct_output.encode()))

    scheduler.UID = 1234
    scheduler.USERNAME = "alice"
    scheduler.CLUSTER_TYPE = cluster
    monkeypatch.setattr(adapter, "redis_connect", lambda: redis)
    monkeypatch.setattr(adapter, "list_failed_jobs", AsyncMock(return_value=[]))
    lookup = Mock(side_effect=lambda uid, job_id, cluster: records[job_id])
    monkeypatch.setattr(adapter, "get_job_info_from_db", lookup)
    monkeypatch.setattr(adapter, "update_job_status", Mock())
    start_update = Mock()
    monkeypatch.setattr(adapter, "update_start_time", start_update)
    stdout = AsyncMock(side_effect=["jupyterlab | extension was successfully loaded.", FileNotFoundError()])
    monkeypatch.setattr(baseadapter, "read_file", stdout)
    readiness_update = Mock()
    monkeypatch.setattr(baseadapter, "update_connect_status", readiness_update)

    results = {job["jobId"]: job for job in asyncio.run(scheduler.query_job())}

    assert lookup.call_count == len(jobs)
    assert {job_id for job_id, result in results.items() if result["connect_sign"] == "True"} == {"102", "103"}
    assert [call.args for call in stdout.await_args_list] == [(1234, "/jobs/103.out"), (1234, "/jobs/106.out")]
    readiness_update.assert_called_once_with(1234, "103", "True", cluster)
    expected_start_updates = ["101", "102", "103"]
    if cluster == "slurm":
        expected_start_updates.append("107")
    assert [
        (call.args, call.kwargs) for call in start_update.call_args_list
    ] == [
        ((1234, job_id, start_time, cluster), {"only_if_missing": True})
        for job_id in expected_start_updates
    ]
    assert results["101"]["jobStartTime"] == start_time


def test_enode_connect_sign_waits_for_gateway(monkeypatch):
    scheduler = htcadapter.HTC_Scheduler.__new__(htcadapter.HTC_Scheduler)
    scheduler.UID = 1234
    scheduler.CLUSTER_TYPE = "htcondor"
    record = {"connect_sign": "False", "outpath": "/jobs/1.out", "iptable_status": 0, "iptable_clean": 0}
    monkeypatch.setattr(baseadapter, "read_file", AsyncMock(return_value="SSH server starting"))
    gateway = AsyncMock(side_effect=[OSError("gateway unavailable"), None])
    monkeypatch.setattr(baseadapter, "create_iptables", gateway)
    update = Mock()
    monkeypatch.setattr(baseadapter, "update_connect_status", update)

    assert asyncio.run(scheduler._probe_job_connection("enode", "1", record)) == "False"
    update.assert_not_called()
    assert asyncio.run(scheduler._probe_job_connection("enode", "1", record)) == "True"
    update.assert_called_once_with(1234, "1", "True", "htcondor")
