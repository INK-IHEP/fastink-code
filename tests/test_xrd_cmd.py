from fastink.storage.xrd import xrd_cmd


def test_xrd_cmd_runs_as_user_even_with_krb5():
    cmd = xrd_cmd(
        ["xrdfs", "root://x", "mkdir", "/workfs2/u"],
        username="alice",
        krb5ccname="/tmp/krb5cc_alice",
        krb5_enabled=True,
    )
    assert cmd == [
        "sudo", "-E", "-u", "alice",
        "xrdfs", "root://x", "mkdir", "/workfs2/u",
    ]


def test_xrd_cmd_without_username_stays_as_is():
    cmd = xrd_cmd(["xrdfs", "root://x", "ls"])
    assert cmd == ["xrdfs", "root://x", "ls"]
