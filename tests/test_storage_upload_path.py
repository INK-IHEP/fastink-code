import asyncio

import pytest

from fastink.storage import xrd
from fastink.storage.utils import PathType

SRC = "/tmp/ink-src"
DST = "/tmp/ink-dst"
MGM = "https://mgm"


@pytest.fixture
def afs_download_tmpdir():
    from pathlib import Path

    Path("/tmp/ink").mkdir(exist_ok=True)


def _run(overwrite=True, exec_result=(0, "", ""), post_type=PathType.FILE):
    calls = []

    async def fake_exec(cmd, **kwargs):
        calls.append(cmd)
        return exec_result

    async def fake_path_exist(name, username="", mgm=None):
        return True, post_type

    async def run():
        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(xrd, "get_krb5cc", lambda **kwargs: (None, None, ""))
            mp.setattr(xrd, "xrd_cmd", lambda base, **kwargs: list(base))
            mp.setattr(xrd, "async_exec", fake_exec)
            mp.setattr(xrd, "path_exist", fake_path_exist)
            return await xrd.upload_file_from_path(
                src_path=SRC, dst=DST, username="alice", mgm=MGM, overwrite=overwrite
            )

    result = asyncio.run(run())
    return result, calls


def test_upload_path_omits_force_when_not_overwriting():
    _, calls = _run(overwrite=False)
    cmd = calls[0]
    assert "-f" not in cmd
    assert cmd[:3] == ["xrdcp", "--retry", "3"]
    assert cmd[3] == SRC
    assert cmd[-1].endswith("/tmp/ink-dst")


def test_upload_path_uses_force_when_overwriting():
    _, calls = _run(overwrite=True)
    cmd = calls[0]
    assert cmd[0] == "xrdcp"
    assert "-f" in cmd
    assert cmd[-1].endswith("/tmp/ink-dst")


def test_upload_path_maps_existing_destination():
    with pytest.raises(FileExistsError):
        _run(overwrite=False, exec_result=(1, "", "file already exists"))


def test_upload_path_maps_permission_denied():
    with pytest.raises(PermissionError):
        _run(exec_result=(1, "", "Permission denied"))


def test_upload_path_raises_on_other_failure():
    with pytest.raises(Exception):
        _run(exec_result=(1, "", "boom"))


def test_upload_path_checks_post_condition():
    with pytest.raises(Exception):
        _run(post_type=PathType.UNKNOWN)


def test_upload_path_afs_branch():
    calls = []

    async def fake_exec(cmd, **kwargs):
        calls.append(cmd)
        return 0, "", ""

    async def fake_path_exist(name, username="", mgm=None):
        return True, PathType.FILE

    async def run():
        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(xrd, "get_krb5cc", lambda **kwargs: (None, None, ""))
            mp.setattr(xrd, "async_exec", fake_exec)
            mp.setattr(xrd, "path_exist", fake_path_exist)
            mp.setattr(xrd.subprocess, "check_output", lambda *a, **k: b"")
            return await xrd.upload_file_from_path(
                src_path=SRC, dst="/afs/ihep.ac.cn/user/file", username="alice",
                mgm=MGM, overwrite=False,
            )

    asyncio.run(run())
    cmd = calls[0]
    assert cmd[:3] == ["sudo", "-E", "-u"]
    assert "xrdcp" in cmd
    assert "-f" not in cmd
    assert cmd[-1] == "/afs/ihep.ac.cn/user/file"


def test_xrd_stream_delegates_non_afs(monkeypatch):
    calls = []

    async def delegated(**kwargs):
        calls.append(kwargs)
        yield b"remote"

    monkeypatch.setattr(xrd.fuse, "get_file_stream", delegated)
    async def run():
        return [chunk async for chunk in xrd.get_file_stream("/store/file", "alice", MGM, False)]
    assert asyncio.run(run()) == [b"remote"]
    assert calls == [{"fname": "/store/file", "username": "alice", "mgm": MGM, "krb5_enabled": False}]


def test_xrd_stream_afs_uses_owner_aklog_and_local_copy(monkeypatch, afs_download_tmpdir):
    calls = []
    source = "/afs/ihep.ac.cn/user/alice/file; touch /tmp/injected"
    async def fake_exec(cmd, **kwargs):
        calls.append(cmd)
        if cmd[-1] == "aklog":
            return 0, "", ""
        if "stat" in cmd:
            return 0, "8 regular file\n", ""
        if "dd" in cmd:
            destination = next(arg[3:] for arg in cmd if arg.startswith("of="))
            assert not __import__("os").path.exists(destination)
            assert destination.startswith("/tmp/ink/tmp-")
            with open(destination, "wb") as stream:
                stream.write(b"afs data")
            return 0, "", ""
        return 0, "", ""

    monkeypatch.setattr(xrd, "get_krb5cc", lambda **kw: (None, None, "/tmp/ccache-owner"))
    monkeypatch.setattr(xrd, "unquote_expand_user", lambda **kw: kw["dname"])
    monkeypatch.setattr(xrd, "path_exist", lambda *a, **kw: pytest.fail("remote path check used"))
    monkeypatch.setattr(xrd, "async_exec", fake_exec)
    async def run():
        return [chunk async for chunk in xrd.get_file_stream(source, "alice", MGM)]
    assert asyncio.run(run()) == [b"afs data"]
    assert calls[0] == ["sudo", "-E", "-u", "alice", "aklog"]
    assert calls[1][:5] == ["sudo", "-E", "-u", "alice", "stat"]
    assert calls[2][:5] == ["sudo", "-E", "-u", "alice", "dd"]
    assert calls[2][5:] == [f"if={source}", calls[2][6], "bs=1048576", f"count={xrd.max_file_size // 1048576 + 1}", "status=none"]
    assert calls[2][6].startswith("of=/tmp/ink/tmp-")
    assert "root://" not in " ".join(calls[2])
    assert calls[3][:5] == ["sudo", "-E", "-u", "alice", "stat"]
    assert all(isinstance(arg, str) for cmd in calls for arg in cmd)


def test_xrd_stream_afs_krb5_false_still_uses_owner_ccache(monkeypatch, afs_download_tmpdir):
    calls = []
    envs = []
    async def fake_exec(cmd, **kwargs):
        calls.append(cmd)
        envs.append(kwargs["env"])
        if "dd" in cmd:
            destination = next(arg[3:] for arg in cmd if arg.startswith("of="))
            open(destination, "wb").close()
        return (0, "0 regular file\n", "") if "stat" in cmd else (0, "", "")
    def owner_ccache(**kwargs):
        assert kwargs["krb5"] is True
        return None, None, "/tmp/owner-cc"
    monkeypatch.setattr(xrd, "get_krb5cc", owner_ccache)
    monkeypatch.setattr(xrd, "unquote_expand_user", lambda **kw: kw["dname"])
    monkeypatch.setattr(xrd, "async_exec", fake_exec)
    async def run():
        return [chunk async for chunk in xrd.get_file_stream("/afs/file", "alice", MGM, False)]
    asyncio.run(run())
    assert calls[0][-1] == "aklog"
    assert envs[0]["KRB5CCNAME"] == "/tmp/owner-cc"


def test_xrd_stream_afs_postcopy_large_rejected_and_cleaned(monkeypatch, afs_download_tmpdir):
    commands = []
    async def fake_exec(cmd, **kwargs):
        commands.append(cmd)
        if cmd[-1] == "aklog":
            return 0, "", ""
        if "stat" in cmd:
            return (0, "1 regular file\n", "") if cmd[-1] == "/afs/file" else (0, "4 regular file\n", "")
        if "dd" in cmd:
            destination = next(arg[3:] for arg in cmd if arg.startswith("of="))
            assert not __import__("os").path.exists(destination)
            with open(destination, "wb") as stream:
                stream.write(b"xxxx")
        return 0, "", ""
    monkeypatch.setattr(xrd, "get_krb5cc", lambda **kw: (None, None, "ccache"))
    monkeypatch.setattr(xrd, "unquote_expand_user", lambda **kw: kw["dname"])
    monkeypatch.setattr(xrd, "async_exec", fake_exec)
    monkeypatch.setattr(xrd, "max_file_size", 4)
    async def run():
        async for _ in xrd.get_file_stream("/afs/file", "alice", MGM):
            pass
    with pytest.raises(IOError):
        asyncio.run(run())
    assert len(commands) == 4
    assert "dd" in commands[2]
    destination = next(arg[3:] for arg in commands[2] if arg.startswith("of="))
    assert not __import__("os").path.exists(destination)


def test_xrd_stream_rejects_oversized_afs_before_copy(monkeypatch):
    commands = []
    async def fake_exec(cmd, **kwargs):
        commands.append(cmd)
        if cmd[-1] == "aklog":
            return 0, "", ""
        return 0, "4 regular file\n", ""
    monkeypatch.setattr(xrd, "get_krb5cc", lambda **kw: (None, None, "cc"))
    monkeypatch.setattr(xrd, "unquote_expand_user", lambda **kw: kw["dname"])
    monkeypatch.setattr(xrd, "async_exec", fake_exec)
    monkeypatch.setattr(xrd, "max_file_size", 4)
    async def run():
        async for _ in xrd.get_file_stream("/afs/file", "alice", MGM):
            pass
    with pytest.raises(IOError):
        asyncio.run(run())
    assert [cmd[-1] for cmd in commands] == ["aklog", "/afs/file"]


@pytest.mark.parametrize(
    "stat_result,stat_err,expected",
    [("", "stat: No such file or directory", FileNotFoundError),
     ("0 directory", "", TypeError), ("", "stat failed", PermissionError)],
)
def test_xrd_stream_afs_stat_errors_stop_before_copy(monkeypatch, stat_result, stat_err, expected):
    calls = []
    async def fake_exec(cmd, **kwargs):
        calls.append(cmd)
        if cmd[-1] == "aklog":
            return 0, "", ""
        return (1 if stat_err else 0), stat_result, stat_err
    monkeypatch.setattr(xrd, "get_krb5cc", lambda **kw: (None, None, "cc"))
    monkeypatch.setattr(xrd, "unquote_expand_user", lambda **kw: kw["dname"])
    monkeypatch.setattr(xrd, "path_exist", lambda *a, **kw: pytest.fail("remote path check used"))
    monkeypatch.setattr(xrd, "async_exec", fake_exec)
    async def run():
        async for _ in xrd.get_file_stream("/afs/file", "alice", MGM):
            pass
    with pytest.raises(expected):
        asyncio.run(run())
    assert [cmd[-1] for cmd in calls] == ["aklog", "/afs/file"]


def test_xrd_stream_afsfoo_delegates(monkeypatch):
    seen = []
    async def delegated(**kwargs):
        seen.append(kwargs)
        yield b"remote"
    monkeypatch.setattr(xrd.fuse, "get_file_stream", delegated)
    async def run():
        return [chunk async for chunk in xrd.get_file_stream("/afsfoo/file", "alice", MGM)]
    assert asyncio.run(run()) == [b"remote"]
    assert seen[0]["fname"] == "/afsfoo/file"
