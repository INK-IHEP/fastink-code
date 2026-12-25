"""Slurm 提交路径：脚本路径必须先于 prepare_submit 的参数（sbatch argv 顺序回归）。"""

import asyncio
from unittest.mock import AsyncMock

from fastink.computing.adapter.hpcadapter import HPC_Scheduler
from fastink.computing.apps import registry, inkterm as app_module
from fastink.computing.tools.common import utils


def test_slurm_script_path_precedes_prepare_submit_arguments(monkeypatch, tmp_path):
    (tmp_path / "apps").mkdir()
    (tmp_path / "apps" / "shell.sh").write_text("#!/bin/sh\n")

    def fake_get_config(section, option=None, fallback=None, **_kwargs):
        if section == "computing" and option == "cluster_scripts":
            return str(tmp_path)
        if section == "computing" and option == "nginx_node":
            return "https://ink.example/"
        if section == "jobtype" and option is None:
            # _requested_job_types 会真的读这个表
            return {"inkterm": {}}
        return fallback

    # hpcadapter 直接 from fastink.common.config import get_config，不走 utils
    from fastink.computing.adapter import hpcadapter as adapter_module
    monkeypatch.setattr(adapter_module, "get_config", fake_get_config)
    # _helpers.get_nginx_node 也直连真实 config，不能让它去找 nginx_node
    monkeypatch.setattr(app_module.H, "get_nginx_node", lambda *a, **k: "https://ink.example/")

    class _EmptyScheduler:
        async def query_job(self, _job_type):
            return []

    monkeypatch.setattr(utils, "get_config", fake_get_config)
    monkeypatch.setattr(utils.common, "upload_file", AsyncMock())
    monkeypatch.setattr(utils.common, "mkdir", AsyncMock())
    monkeypatch.setattr(utils, "change_username_to_uid", lambda _u: 0)
    monkeypatch.setattr(utils, "get_extra_job_config", lambda *_: {})
    queried_clusters = []

    def fake_scheduler(cluster_id, _username):
        queried_clusters.append(cluster_id)
        return _EmptyScheduler()

    monkeypatch.setattr(app_module, "get_scheduler", fake_scheduler)

    scheduler = object.__new__(HPC_Scheduler)
    scheduler.USERNAME = "alice"
    scheduler.XROOTD_PATH = ""
    scheduler.CLUSTER_TYPE = "slurm"

    registry.discover()
    cmd, _, _ = asyncio.run(
        scheduler._gen_slurm_submit_cmd(
            cpu=1, mem=100, jobname="j", jobtype="inkterm",
            jobdir=str(tmp_path / "job"), partition=None, account=None, qos=None,
        )
    )

    # 第一个位置参数必须是脚本路径；prepare_submit 的参数只能跟在它后面
    assert cmd.index("shell.sh") < cmd.index("$(ClusterId)")
    assert "https://ink.example" in cmd
    assert "alice" in cmd
    # 单例检查只看本次 Slurm 提交，不能再去查询无关的 HTC（反之亦然）。
    assert queried_clusters == ["slurm"]

    # 运行期文件也必须真的被上传（不只测 argv）：upload_app_extra_files 被调用过
    upload = utils.common.upload_file
    dsts = [call.kwargs["dst"] for call in upload.await_args_list]
    assert any(dst.endswith("/server.py") for dst in dsts), dsts
