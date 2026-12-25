import asyncio
import shlex
import zipfile
from unittest.mock import patch

from fastink.storage import xrd


def _patches(captured, archive):
    async def fake_shell(cmd, env, timeout):
        captured["cmd"] = cmd
        with zipfile.ZipFile(archive, "w") as zf:
            zf.writestr("archive-entry", "x")
        return 0, b"", b""

    return (
        patch.object(xrd, "get_krb5cc", lambda **kwargs: (None, None, None)),
        patch.object(xrd, "xrd_env", lambda **kwargs: {}),
        patch.object(xrd, "async_shell", fake_shell),
    )


def test_archive_shell_quotes_filenames_with_both_quotes(tmp_path):
    archive = tmp_path / "archive.zip"
    target = "/data"
    fname = "a'b\"c"
    flist = [{"path": f"{target}/{fname}", "type": "file", "size": 1}]
    captured = {}
    p1, p2, p3 = _patches(captured, archive)
    with p1, p2, p3:
        assert asyncio.run(
            xrd.prepare_zip_file(
                str(archive), target, flist, username="alice", mgm="https://mgm"
            )
        )

    cmd = captured["cmd"]
    parts = shlex.split(cmd)
    assert parts[:4] == ["bash", "-o", "pipefail", "-c"]
    script = parts[4]
    assert shlex.quote(f"https://mgm/{target}/{fname}") in script
    assert shlex.quote(f"@={fname}") in script
    assert f'"{fname}"' not in script


def test_archive_rejects_windows_separator(tmp_path):
    archive = tmp_path / "archive.zip"
    flist = [{"path": "/data/..\\evil", "type": "file", "size": 1}]
    captured = {}
    p1, p2, p3 = _patches(captured, archive)
    with p1, p2, p3:
        assert not asyncio.run(
            xrd.prepare_zip_file(
                str(archive), "/data", flist, username="alice", mgm="https://mgm"
            )
        )
    assert not archive.exists()


def test_archive_rejects_newline_in_name_and_removes_archive(tmp_path):
    archive = tmp_path / "archive.zip"
    flist = [{"path": "/data/a\nb", "type": "file", "size": 1}]
    captured = {}
    p1, p2, p3 = _patches(captured, archive)
    with p1, p2, p3:
        assert not asyncio.run(
            xrd.prepare_zip_file(
                str(archive), "/data", flist, username="alice", mgm="https://mgm"
            )
        )
    assert not archive.exists()
    assert "cmd" not in captured
