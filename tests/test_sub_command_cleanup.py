"""sub_command must reap the whole process group on every exit path.

A login shell started by `su -` sources the user's profile, which may launch
background daemons via `nohup ... &`.  Those daemons stay in the command's
process group and must not outlive the command, whether it succeeds, times
out, or exits non-zero.  Tests use a temporary local user and run as root.
"""

import asyncio
import os
import pwd
import shutil
import subprocess
import time

import pytest

from fastink.computing.tools.common.utils import sub_command


pytestmark = pytest.mark.skipif(
    os.geteuid() != 0 or not shutil.which("su") or not shutil.which("useradd"),
    reason="requires root and su/useradd to exercise a real login profile",
)

_USER = "ink_profile_leak_test"
_UID = 45678


def _no_test_daemon():
    # pgrep returns 1 for "no match"; any other non-zero status (including
    # pgrep missing or /proc errors) must not be mistaken for a clean result.
    return subprocess.run(
        ["pgrep", "-f", "sleep 3000"], capture_output=True
    ).returncode == 1


def _assert_no_test_daemon():
    # Give SIGKILL delivery a moment to settle before inspecting ps.
    time.sleep(0.2)
    assert _no_test_daemon(), "profile-spawned daemon survived sub_command"


@pytest.fixture()
def profile_user():
    # This image symlinks /etc/passwd to /etc-init/passwd, which useradd(8)
    # cannot handle.  Append the account directly instead; the account is only
    # created inside the disposable test container's /etc-init copy.
    original_sizes = {}
    if os.path.exists("/etc-init/passwd"):
        try:
            pwd.getpwnam(_USER)
        except KeyError:
            entries = {
                "passwd": f"{_USER}:x:{_UID}:{_UID}:profile leak test:/home/{_USER}:/bin/bash\n",
                "group": f"{_USER}:x:{_UID}:\n",
                "shadow": f"{_USER}:!:20000:0:99999:7:::\n",
                "gshadow": f"{_USER}:!::{_USER}\n",
            }
            for filename, line in entries.items():
                path = f"/etc-init/{filename}"
                original_sizes[path] = os.path.getsize(path)
                with open(path, "a") as f:
                    f.write(line)
        home = f"/home/{_USER}"
        os.makedirs(home, exist_ok=True)
        os.chown(home, _UID, _UID)
    else:
        subprocess.run(["userdel", "-r", _USER], capture_output=True)
        subprocess.run(
            ["useradd", "-m", "-u", str(_UID), "-s", "/bin/bash", _USER],
            check=True,
            capture_output=True,
        )
        home = pwd.getpwnam(_USER).pw_dir
    profile = (
        "nohup sleep 3000 >/dev/null 2>&1 &\n"
        "export INK_TEST_PROFILE_MARK=profile-loaded\n"
    )
    # bash login shells read .bash_profile; writing .profile as well would be
    # dead test code and could mask a broken login-shell setup.
    path = os.path.join(home, ".bash_profile")
    with open(path, "w") as f:
        f.write(profile)
    os.chown(path, _UID, _UID)
    os.chown(home, _UID, _UID)
    yield _USER
    if original_sizes:
        for path, size in original_sizes.items():
            os.truncate(path, size)
        shutil.rmtree(home, ignore_errors=True)
    else:
        subprocess.run(["userdel", "-r", _USER], capture_output=True)
    # Last-resort cleanup so a failed implementation cannot leak test daemons.
    subprocess.run(["pkill", "-9", "-f", "sleep 3000"], capture_output=True)


@pytest.mark.parametrize("command,timeout,error_match", [
    ('echo "$INK_TEST_PROFILE_MARK ok"', 10, None),
    ("exit 7", 10, "submit failed"),
    ("sleep 999", 1, "timed out"),
])
def test_sub_command_kills_profile_background_daemons(profile_user, command, timeout, error_match):
    if error_match is None:
        out = asyncio.run(sub_command(f"su - {profile_user} -c '{command}'", timeout, "failed", "timeout"))
        # Proves the login profile really was sourced, so the daemon existed.
        assert b"profile-loaded ok" in out
    else:
        with pytest.raises(Exception, match=error_match):
            asyncio.run(
                sub_command(f"su - {profile_user} -c '{command}'", timeout, "submit failed", "timed out")
            )
    _assert_no_test_daemon()
