"""inkterm JobApp + run.sh contract (offline; helper seams are patched)."""

import asyncio
import subprocess
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from fastink.computing.apps import registry
from fastink.computing.apps import inkterm as app_module
from fastink.computing.apps.inkterm import InktermApp

APP_DIR = Path(__file__).parents[1] / "src" / "fastink" / "computing" / "apps" / "inkterm"
APP = InktermApp()

helpers = SimpleNamespace(
    read_login_info=AsyncMock(
        return_value=(None, {"HOST": "wn01", "PORT": "51234", "KEY": "key-123"})
    ),
    parse_hostport=lambda info: (info.get("HOST"), info.get("PORT")),
    parse_info=lambda info, key: info.get(key),
    get_nginx_node=MagicMock(return_value="https://ink.example/"),
    http_500=MagicMock(side_effect=lambda message: RuntimeError(message)),
)


@pytest.fixture(autouse=True)
def _stub_seams(monkeypatch):
    helpers.read_login_info.return_value = (
        None, {"HOST": "wn01", "PORT": "51234", "KEY": "key-123"},
    )
    helpers.get_nginx_node.return_value = "https://ink.example/"
    for name in ("read_login_info", "parse_hostport", "parse_info",
                 "get_nginx_node", "http_500"):
        monkeypatch.setattr(app_module.H, name, getattr(helpers, name))

    class _EmptyScheduler:
        async def query_job(self, _job_type):
            return []

    # 默认站点只有 HTC、没有同类作业；专项用例再替换配置或调度器。
    monkeypatch.setattr(
        app_module, "get_config",
        lambda section, option, fallback=None: (
            ["htcondor"] if (section, option) == ("computing", "cluster_list") else fallback
        ),
    )
    monkeypatch.setattr(app_module, "get_scheduler", lambda *a, **k: _EmptyScheduler())


def test_registered_under_inkterm():
    registry.discover()
    app = registry.get("inkterm")
    assert isinstance(app, InktermApp)
    assert app.noenv is True
    assert app.submit_permission is None
    assert app.nginx_template == "nginx.location.conf"
    assert app.start_keywords == ["[INK] inkterm ready"]
    # server.py 与其 stdlib 运行包必须随 run.sh 一起上传，且都在仓库里
    assert "server.py" in app.extra_files
    assert "apps/webssh/session.py" in app.extra_files
    for rel in app.extra_files:
        assert (APP_DIR / rel).is_file(), rel


def test_prepare_submit_passes_origin_and_owner():
    args = asyncio.run(APP.prepare_submit(username="alice", uid=1000, job_dir="/job")).split()
    assert args == ["$(ClusterId)", "https://ink.example", "alice"]


def test_prepare_submit_rejects_a_second_job(monkeypatch):
    """HTC 空结果不能短路 Slurm：配置两个调度器时必须继续查到 Slurm。"""
    calls = []

    class _EmptyScheduler:
        async def query_job(self, _job_type):
            return []

    class _RunningScheduler:
        async def query_job(self, _job_type):
            return [{"jobId": 7, "jobStatus": "RUNNING"}]

    def fake_scheduler(name, _username):
        calls.append(name)
        return _EmptyScheduler() if name == "htcondor" else _RunningScheduler()

    monkeypatch.setattr(
        app_module, "get_config",
        lambda section, option, fallback=None: ["htcondor", "slurm"],
    )
    monkeypatch.setattr(app_module, "get_scheduler", fake_scheduler)
    with pytest.raises(RuntimeError, match="already have a running inkterm job"):
        asyncio.run(APP.prepare_submit(username="alice", uid=1000, job_dir="/job"))
    assert calls == ["htcondor", "slurm"]


def test_prepare_submit_uses_only_the_submission_cluster(monkeypatch):
    """HTC 提交不查询无关的 Slurm，避免 sacct 故障挡住 HTC inkterm。"""
    calls = []

    class _EmptyScheduler:
        async def query_job(self, _job_type):
            return []

    def fake_scheduler(name, _username):
        calls.append(name)
        return _EmptyScheduler()

    monkeypatch.setattr(
        app_module, "get_config",
        lambda section, option, fallback=None: ["htcondor", "slurm"],
    )
    monkeypatch.setattr(app_module, "get_scheduler", fake_scheduler)
    args = asyncio.run(APP.prepare_submit(
        username="alice", uid=1000, job_dir="/job", cluster_id="htcondor"
    )).split()
    assert args == ["$(ClusterId)", "https://ink.example", "alice"]
    assert calls == ["htcondor"]


def test_prepare_submit_fails_closed_when_scheduler_query_fails(monkeypatch):
    class _BrokenScheduler:
        async def query_job(self, _job_type):
            raise ConnectionError("scheduler unavailable")

    monkeypatch.setattr(app_module, "get_scheduler", lambda *a, **k: _BrokenScheduler())
    with pytest.raises(RuntimeError, match="Unable to verify existing inkterm jobs"):
        asyncio.run(APP.prepare_submit(username="alice", uid=1000, job_dir="/job"))


def test_prepare_submit_allows_the_first_job(monkeypatch):
    class _Scheduler:
        async def query_job(self, _job_type):
            return []

    monkeypatch.setattr(app_module, "get_scheduler", lambda *a, **k: _Scheduler())
    args = asyncio.run(APP.prepare_submit(username="alice", uid=1000, job_dir="/job")).split()
    assert args == ["$(ClusterId)", "https://ink.example", "alice"]


def test_prepare_submit_requires_origin():
    helpers.get_nginx_node.return_value = ""
    try:
        with pytest.raises(RuntimeError):
            asyncio.run(APP.prepare_submit(username="alice", uid=1000, job_dir="/job"))
    finally:
        helpers.get_nginx_node.return_value = "https://ink.example/"


def test_connect_uses_the_recorded_entry():
    result = asyncio.run(APP.connect(job_id=1, uid=1000, cluster_id="htc"))
    assert result.host == "wn01"
    assert result.port == "51234"
    assert result.token == "key-123"
    assert result.url == "https://ink.example/inkterm/wn01/51234"
    # base 是**路径前缀**（前端 location.host + base 拼 WS），绝不能带 scheme/host
    assert result.extra["base"] == "/inkterm/wn01/51234"
    assert not result.extra["base"].startswith(("http://", "https://"))
    # 没有 passwd：有了它网关会注入 Basic Auth
    assert result.passwd is None


def test_connect_percent_encodes_the_key():
    helpers.read_login_info.return_value = (
        None, {"HOST": "wn01", "PORT": "51234", "KEY": "a+b/c=d%f"},
    )
    try:
        result = asyncio.run(APP.connect(job_id=7, uid=1000, cluster_id="htc"))
        assert result.url == "https://ink.example/inkterm/wn01/51234"
        assert "?" not in result.url
    finally:
        helpers.read_login_info.return_value = (
            None, {"HOST": "wn01", "PORT": "51234", "KEY": "key-123"},
        )


def test_connect_keeps_a_recorded_public_url():
    helpers.read_login_info.return_value = (
        None,
        {
            "HOST": "wn01", "PORT": "51234", "KEY": "key-123",
            "PUBLIC_URL": "https://ink.example:8443/inkterm/wn01/51234",
        },
    )
    result = asyncio.run(APP.connect(job_id=1, uid=1000, cluster_id="htc"))
    assert result.url == "https://ink.example:8443/inkterm/wn01/51234"


def test_run_sh_syntax_and_function_definitions():
    run_sh = APP_DIR / "run.sh"
    subprocess.run(["bash", "-n", str(run_sh)], check=True)
    # Slurm 的 $(ClusterId) 不会被展开，必须优先使用调度器环境里的真实作业号。
    assert 'JOB_ID="${SLURM_JOB_ID:-${1:-0}}"' in run_sh.read_text()
    # 只 source 函数体，确认看门狗要用的函数确实存在：bash -n 查不出"调用了
    # 没定义的函数"，而那正是 ASIC 事故的根因。整段 source 会连 set -u、
    # 未传参的 $3 和 get_free_port 一起执行，不是这里要测的东西。
    lines = run_sh.read_text().splitlines()
    start = next(i for i, line in enumerate(lines) if line.startswith("ink_active_inkterm() {"))
    end = next(i for i in range(start + 1, len(lines)) if lines[i] == "}")
    defs = "\n".join(lines[start:end + 1])
    proc = subprocess.run(
        ["bash", "-c", "source /dev/stdin; declare -F ink_active_inkterm"],
        input=defs.encode(), capture_output=True,
    )
    assert proc.returncode == 0, proc.stderr.decode()

    # 共享 launcher 必须真的提供 run.sh 调用的那几个函数
    shared = APP_DIR.parent / "shell.sh"
    shared_text = shared.read_text()
    for fn in ("ink_watchdog", "ink_set_deadlines", "ink_active_codeserver"):
        assert f"{fn}() {{" in shared_text, fn
        assert fn in run_sh.read_text(), fn
