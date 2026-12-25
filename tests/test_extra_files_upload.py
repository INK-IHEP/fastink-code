"""JobApp.extra_files are uploaded next to run.sh, with parent dirs created."""

import asyncio
from unittest.mock import AsyncMock

from fastink.computing.apps import registry
from fastink.computing.tools.common import utils


class FakeApp:
    def __init__(self, root, files):
        self._root = root
        self.extra_files = files

    def app_dir(self):
        return self._root


def _write(root, rel, text):
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    return text


def test_nested_files_get_parent_dirs_and_content(monkeypatch, tmp_path):
    _write(tmp_path, "server.py", "print('server')\n")
    _write(tmp_path, "apps/webssh/protocol.py", "PROTOCOL = 1\n")
    app = FakeApp(tmp_path, ["server.py", "apps/webssh/protocol.py"])

    mkdir = AsyncMock()
    upload = AsyncMock()
    monkeypatch.setattr(utils.common, "mkdir", mkdir)
    monkeypatch.setattr(utils.common, "upload_file", upload)
    jobdir = tmp_path / "job"
    jobdir.mkdir()

    asyncio.run(utils.upload_app_extra_files(app, str(jobdir), "alice", "root://x"))

    mkdir.assert_awaited_once_with(f"{jobdir}/apps/webssh", username="alice", mgm="root://x")
    dsts = [call.kwargs["dst"] for call in upload.await_args_list]
    assert dsts == [f"{jobdir}/server.py", f"{jobdir}/apps/webssh/protocol.py"]
    contents = [call.kwargs["src_data"] for call in upload.await_args_list]
    assert contents[0] == b"print('server')\n"
    assert contents[1] == b"PROTOCOL = 1\n"


def test_generate_condor_submit_uploads_extra_files(monkeypatch, tmp_path):
    """HTCondor 提交路径也必须真的上传 extra_files（不只测 helper）。"""
    (tmp_path / "apps").mkdir()
    (tmp_path / "apps" / "shell.sh").write_text("#!/bin/sh\n")
    run_script = tmp_path / "run.sh"
    run_script.write_text("#!/bin/sh\n")

    class FakeApp:
        name = "inkterm"
        request_defaults = {}
        extra_files = ["server.py", "apps/webssh/protocol.py"]

        def run_script_path(self):
            return run_script

        def app_dir(self):
            return tmp_path

        async def prepare_submit(self, **_kwargs):
            prepared_clusters.append(_kwargs.get("cluster_id"))
            return _kwargs.get("arguments")

    (tmp_path / "server.py").write_text("print('server')\n")
    (tmp_path / "apps").mkdir(exist_ok=True)
    (tmp_path / "apps" / "webssh").mkdir(exist_ok=True)
    (tmp_path / "apps" / "webssh" / "protocol.py").write_text("P = 1\n")

    def fake_get_config(section, option=None, fallback=None, **_kwargs):
        if section == "storage" and option == "xrd_host":
            return ""
        if section == "computing" and option == "cluster_scripts":
            return str(tmp_path)
        return fallback

    uploaded = []
    prepared_clusters = []

    async def upload_file(**kwargs):
        uploaded.append(kwargs["dst"])

    monkeypatch.setattr(registry, "try_get", lambda _job_type: FakeApp())
    monkeypatch.setattr(utils, "get_config", fake_get_config)
    monkeypatch.setattr(utils, "change_username_to_uid", lambda _u: 0)
    monkeypatch.setattr(utils, "get_extra_job_config", lambda *_: {})
    monkeypatch.setattr(utils.common, "upload_file", upload_file)
    monkeypatch.setattr(utils.common, "mkdir", AsyncMock())

    asyncio.run(utils.generate_condor_submit("alice", 1, 100, "inkterm", str(tmp_path)))

    assert f"{tmp_path}/server.py" in uploaded
    assert f"{tmp_path}/apps/webssh/protocol.py" in uploaded
    assert prepared_clusters == ["htcondor"]


def test_generate_condor_sync_submit_uploads_extra_files(monkeypatch, tmp_path):
    """condor sync 提交路径也必须真的上传 extra_files（不只测 helper）。"""
    (tmp_path / "apps").mkdir()
    (tmp_path / "apps" / "shell.sh").write_text("#!/bin/sh\n")
    run_script = tmp_path / "run.sh"
    run_script.write_text("#!/bin/sh\n")

    class FakeApp:
        name = "inkterm"
        request_defaults = {}
        extra_files = ["server.py"]

        def run_script_path(self):
            return run_script

        def app_dir(self):
            return tmp_path

        async def prepare_submit(self, **_kwargs):
            prepared_clusters.append(_kwargs.get("cluster_id"))
            return _kwargs.get("arguments")

    (tmp_path / "server.py").write_text("print('server')\n")

    def fake_get_config(section, option=None, fallback=None, **_kwargs):
        if section == "storage" and option == "xrd_host":
            return ""
        if section == "computing" and option == "cluster_scripts":
            return str(tmp_path)
        return fallback

    uploaded = []
    prepared_clusters = []

    async def upload_file(**kwargs):
        uploaded.append(kwargs["dst"])

    monkeypatch.setattr(registry, "try_get", lambda _job_type: FakeApp())
    monkeypatch.setattr(utils, "get_config", fake_get_config)
    monkeypatch.setattr(utils, "change_username_to_uid", lambda _u: 0)
    monkeypatch.setattr(utils, "get_extra_job_config", lambda *_: {})
    monkeypatch.setattr(utils.common, "upload_file", upload_file)
    monkeypatch.setattr(utils.common, "mkdir", AsyncMock())

    # 不传 job_script/script_path，才能走 JobApp 的 run.sh + extra_files 分支；
    # 传 job_script 会走通用脚本分支，本来就不上传 app 运行期文件。
    asyncio.run(utils.generate_condor_sync_submit(
        "alice", 1, 100, str(tmp_path), "inkterm"
    ))

    assert f"{tmp_path}/server.py" in uploaded
    assert prepared_clusters == ["htcondor"]


def test_no_extra_files_means_no_io(monkeypatch, tmp_path):
    app = FakeApp(tmp_path, [])
    mkdir = AsyncMock()
    upload = AsyncMock()
    monkeypatch.setattr(utils.common, "mkdir", mkdir)
    monkeypatch.setattr(utils.common, "upload_file", upload)

    asyncio.run(utils.upload_app_extra_files(app, str(tmp_path), "alice", "root://x"))
    assert mkdir.await_count == 0
    assert upload.await_count == 0

    asyncio.run(utils.upload_app_extra_files(None, str(tmp_path), "alice", "root://x"))
    assert mkdir.await_count == 0
    assert upload.await_count == 0
