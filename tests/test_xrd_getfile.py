import asyncio

import fastink.storage.xrd as xrd

# xrootd 6 shape, dotfile, zone column included.
LS_LINE = "-rw------- root root 12 2026-11-24 06:24:08 +0000 /home/x/.bashrc"


async def _fake_exec(cmd, env=None, timeout=60, decode=False, src_data=None):
    if "stat" in cmd:
        return 0, "Flags: 17 (XBitSet|IsReadable)\n", ""
    if "ls" in cmd:
        return 0, LS_LINE + "\n", ""
    return 0, b"twelve-bytes", b""


def test_get_file_downloads_a_dotfile(monkeypatch):
    monkeypatch.setattr(xrd, "get_krb5cc", lambda **kwargs: (1000, "test", ""))
    monkeypatch.setattr(xrd, "async_exec", _fake_exec)
    assert asyncio.run(xrd.get_file(fname="/home/x/.bashrc")) == b"twelve-bytes"
