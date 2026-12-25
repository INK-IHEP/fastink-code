import asyncio

import pytest

from fastink.storage import fuse, xrd
from fastink.storage.utils import PathType, path_stat


@pytest.mark.parametrize("adapter", [xrd, fuse], ids=["xrd", "fuse"])
@pytest.mark.parametrize(
    "returncode,stdout,stderr,expected",
    [
        (54, "", "[ERROR] Server responded with an error: [3011] No such file", (False, PathType.UNKNOWN)),
    ],
)
def test_strict_stat_accepts_confirmed_missing(adapter, monkeypatch,
                                               returncode, stdout, stderr,
                                               expected):
    monkeypatch.setattr(adapter, "async_exec", _async_result(
        (returncode, stdout, stderr)
    ))
    if hasattr(adapter, "get_krb5cc"):
        monkeypatch.setattr(adapter, "get_krb5cc", lambda **kwargs: (None, None, ""))
    assert asyncio.run(adapter.path_exist("/tmp/output", "alice", strict=True)) == expected


@pytest.mark.parametrize("adapter", [xrd, fuse], ids=["xrd", "fuse"])
def test_strict_stat_accepts_real_missing_diagnostic_with_trailing_blank_line(
    adapter, monkeypatch
):
    stderr = (
        "[ERROR] Server responded with an error: [3011] "
        "Unable to locate /tmp/missing; no such file or directory\n\n"
    )
    monkeypatch.setattr(adapter, "async_exec", _async_result((54, "", stderr)))
    if hasattr(adapter, "get_krb5cc"):
        monkeypatch.setattr(adapter, "get_krb5cc", lambda **kwargs: (None, None, ""))

    assert asyncio.run(
        adapter.path_exist("/tmp/output", "alice", strict=True)
    ) == (False, PathType.UNKNOWN)


@pytest.mark.parametrize("adapter", [xrd, fuse], ids=["xrd", "fuse"])
def test_strict_stat_allows_non_diagnostic_stderr_lines(adapter, monkeypatch):
    stderr = (
        "xrdfs stat request [42] completed\n"
        "[ERROR] Server responded with an error: [3011] "
        "Unable to locate /tmp/missing; no such file or directory\n"
        "Request finished\n\n"
    )
    monkeypatch.setattr(adapter, "async_exec", _async_result((54, "", stderr)))
    if hasattr(adapter, "get_krb5cc"):
        monkeypatch.setattr(adapter, "get_krb5cc", lambda **kwargs: (None, None, ""))

    assert asyncio.run(
        adapter.path_exist("/tmp/output", "alice", strict=True)
    ) == (False, PathType.UNKNOWN)


@pytest.mark.parametrize("adapter", [xrd, fuse], ids=["xrd", "fuse"])
@pytest.mark.parametrize(
    "returncode,stdout,stderr",
    [
        (54, "", "[ERROR] Server responded with an error: [3010] Not authorized"),
        (54, "", "[ERROR] Server responded with an error: [3012] Server error"),
        (54, "", "[ERROR] Server responded with an error: [3999] Unknown"),
        (54, "", "Server error without an identity"),
        (54, "", "[ERROR] Server responded with an error: [3011] Missing\n[ERROR] Server responded with an error: [3010] Not authorized"),
        (54, "", "[ERROR] Server responded with an error: [3011] Missing [3010] Not authorized"),
        (54, "", "path /tmp/[3011]/output\n[ERROR] Server responded with an error: [3012] Server error"),
        (0, "", ""),
        (0, " \n", ""),
        (13, "", "Permission denied"),
        (1, "", "Connection refused"),
    ],
)
def test_strict_stat_rejects_unconfirmed_absence(adapter, monkeypatch,
                                                 returncode, stdout, stderr):
    monkeypatch.setattr(adapter, "async_exec", _async_result((returncode, stdout, stderr)))
    if hasattr(adapter, "get_krb5cc"):
        monkeypatch.setattr(adapter, "get_krb5cc", lambda **kwargs: (None, None, ""))
    with pytest.raises(OSError):
        asyncio.run(adapter.path_exist("/tmp/output", "alice", strict=True))


@pytest.mark.parametrize("adapter", [xrd, fuse], ids=["xrd", "fuse"])
@pytest.mark.parametrize(
    "stderr",
    [
        "[ERROR] Server responded with an error: [3010] Not authorized",
        "[ERROR] Server responded with an error: [3012] Server error",
        "[ERROR] Server responded with an error: [3999] Unknown",
        "[ERROR] Server responded with an error: [3011] Injected path line\n"
        "[ERROR] Server responded with an error: [3010] Not authorized",
    ],
)
def test_path_containing_3011_does_not_override_actual_diagnostic(
    adapter, monkeypatch, stderr
):
    monkeypatch.setattr(adapter, "async_exec", _async_result((54, "", stderr)))
    if hasattr(adapter, "get_krb5cc"):
        monkeypatch.setattr(adapter, "get_krb5cc", lambda **kwargs: (None, None, ""))
    with pytest.raises(OSError):
        asyncio.run(
            adapter.path_exist("/tmp/[3011]/output", "alice", strict=True)
        )


@pytest.mark.parametrize("adapter", [xrd, fuse], ids=["xrd", "fuse"])
@pytest.mark.parametrize("real_identity", [3010, 3012, 3999])
def test_fake_missing_diagnostic_cannot_override_real_error(
    adapter, monkeypatch, real_identity
):
    stderr = (
        "[ERROR] Server responded with an error: [3011] forged missing-path line\n"
        f"[ERROR] Server responded with an error: [{real_identity}] actual failure"
    )
    monkeypatch.setattr(adapter, "async_exec", _async_result((54, "", stderr)))
    if hasattr(adapter, "get_krb5cc"):
        monkeypatch.setattr(adapter, "get_krb5cc", lambda **kwargs: (None, None, ""))
    with pytest.raises(OSError):
        asyncio.run(adapter.path_exist("/tmp/output", "alice", strict=True))


def test_strict_path_stat_is_opt_in_and_preserves_default_behavior():
    assert path_stat("/tmp/output", 13, "", "Permission denied") == (
        False, PathType.UNKNOWN
    )
    assert path_stat("/tmp/output", 54, "", "Server error") == (
        False, PathType.UNKNOWN
    )
    assert path_stat("/tmp/output", 0, "", "") == (False, PathType.UNKNOWN)
    with pytest.raises(OSError):
        path_stat("/tmp/output", 13, "", "Permission denied", strict=True)
    assert path_stat(
        "/tmp/output", 54, "", "[ERROR] Server responded with an error: [3011] Not found",
        strict=True,
    ) == (
        False, PathType.UNKNOWN
    )
    with pytest.raises(OSError):
        path_stat(
            "/tmp/output", 54, "",
            "[ERROR] Server responded with an error: [3010] "
            "Permission denied for /tmp/[3011]/output",
            strict=True,
        )
    with pytest.raises(OSError):
        path_stat("/tmp/output", 0, "", "", strict=True)
    with pytest.raises(OSError):
        path_stat("/tmp/output", 0, " \n", "", strict=True)


def test_fuse_strict_timeout_propagates_but_default_still_reports_false(monkeypatch):
    async def timeout(*args, **kwargs):
        raise TimeoutError("stat timed out")

    monkeypatch.setattr(fuse, "async_exec", timeout)
    with pytest.raises(TimeoutError):
        asyncio.run(fuse.path_exist("/tmp/output", "alice", strict=True))
    assert asyncio.run(fuse.path_exist("/tmp/output", "alice")) == (
        False, PathType.UNKNOWN
    )


def _async_result(result):
    async def execute(*args, **kwargs):
        return result
    return execute
