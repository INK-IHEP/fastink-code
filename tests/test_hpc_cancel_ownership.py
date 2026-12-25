import asyncio
import json
from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy.exc import NoResultFound

from fastink.computing.adapter.hpcadapter import HPC_Scheduler


class FakeRedis:
    def __init__(self, values=None, queue=None):
        self.values = values or {}
        self.queue = queue or []
        self.lrem_calls = []
        self.set_calls = []

    async def get(self, key):
        return self.values.get(key)

    async def set(self, key, value, ex=None):
        self.set_calls.append((key, value, ex))
        self.values[key] = value

    async def lrange(self, key, start, end):
        return list(self.queue)

    async def lrem(self, key, count, raw):
        self.lrem_calls.append((key, raw))
        self.queue = [item for item in self.queue if item != raw]
        return 1


def _adapter(username="alice", uid=123):
    adapter = object.__new__(HPC_Scheduler)
    adapter.USERNAME = username
    adapter.UID = uid
    adapter.CLUSTER_TYPE = "slurm"
    return adapter


def test_queue_removal_is_scoped_to_the_scheduler_user():
    alice = json.dumps({"username": "alice", "submit_uuid": "u-1"})
    bob = json.dumps({"username": "bob", "submit_uuid": "u-1"})
    redis = FakeRedis(queue=[alice, bob])
    adapter = _adapter("alice")

    with patch("fastink.computing.adapter.hpcadapter.redis_connect", lambda: redis):
        removed = asyncio.run(
            adapter._remove_job_from_queue_by_uuid("slurm_submitting_jobs", "u-1")
        )

    assert removed is True
    assert redis.lrem_calls == [("slurm_submitting_jobs", alice)]
    assert redis.queue == [bob]


def test_cancel_explicit_unowned_job_does_not_scancel():
    redis = FakeRedis()
    adapter = _adapter("alice")
    sub_command = AsyncMock()

    with patch("fastink.computing.adapter.hpcadapter.redis_connect", lambda: redis), patch(
        "fastink.computing.adapter.hpcadapter.delete_failed_job",
        AsyncMock(return_value=False),
    ), patch(
        "fastink.computing.adapter.hpcadapter.get_job_info",
        side_effect=NoResultFound(),
    ), patch(
        "fastink.computing.adapter.hpcadapter.sub_command", sub_command
    ):
        with pytest.raises(ValueError, match="Job not found"):
            asyncio.run(adapter.cancel_job(job_id="123"))

    sub_command.assert_not_awaited()


def test_cancel_submit_uuid_resolves_string_job_id_and_checks_ownership():
    redis = FakeRedis(values={"submit_uuid:slurm:u-1": "123"})
    adapter = _adapter("alice")
    sub_command = AsyncMock()
    mark_hidden = AsyncMock()

    with patch("fastink.computing.adapter.hpcadapter.redis_connect", lambda: redis), patch(
        "fastink.computing.adapter.hpcadapter.delete_failed_job",
        AsyncMock(return_value=False),
    ), patch(
        "fastink.computing.adapter.hpcadapter.get_job_info",
        return_value=("batch", "COMPLETED", 0, 0),
    ), patch(
        "fastink.computing.adapter.hpcadapter.sub_command", sub_command
    ), patch.object(
        adapter, "_mark_terminal_job_hidden", mark_hidden
    ):
        result = asyncio.run(adapter.cancel_job(submit_uuid="u-1"))

    assert result["job_id"] == "123"
    assert result["hidden"] is True
    sub_command.assert_not_awaited()
    mark_hidden.assert_awaited_once_with("123")
