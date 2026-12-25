"""Tests for the VNC in-session autostart hook and Xvnc teardown in shell.sh.

Drives the real ``ink_run_vnc_session`` in a subprocess against fake TurboVNC /
noVNC binaries, so the behaviours that matter for a bundled-GUI app (junosw ->
serena) are pinned:

* the autostart command runs with the session's DISPLAY;
* ``INK_VNC_AUTOSTART_ENDS_SESSION=1`` makes the GUI's exit end the whole
  session, within seconds rather than one full INK_CHECK_INTERVAL;
* teardown leaves nothing behind -- noVNC, websockify AND the Xvnc server are all
  reaped.  Xvnc used to survive the job (cleanup only handled noVNC), which is
  why the startup path has always had to sweep "stale VNC sessions and X locks
  from a previous job";
* without the hook, or without ENDS_SESSION, the session behaves exactly as
  before -- the four existing VNC-family apps are unaffected.

``ink_ink_root`` (the ``../../envs`` depth fix) is covered separately in
tests/test_shell_ink_root.py.
"""

import os
import signal
import subprocess
import time
from pathlib import Path

import pytest

SHELL_SH = (
    Path(__file__).resolve().parents[1] / "src" / "fastink" / "computing" / "apps" / "shell.sh"
)
HANDOFF_MARKER = "# -- hand off to the app's run.sh --"

# A fake Xvnc: binds the port the monitor loop polls, and advertises itself as
# "Xvnc ... -rfbport N" in argv[0] so cleanup()'s /proc cmdline check matches.
FAKE_XVNC_PY = """
import socket, sys, time
p = int(sys.argv[1])
s = socket.socket()
s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind(("0.0.0.0", p))
s.listen(5)
time.sleep(300)
"""


# A minimal `ss -ltn` stand-in: the vscode-dev server image has no iproute, and
# the monitor loop polls listening ports through SS_CMD. Reading /proc keeps it
# honest -- a dead fake Xvnc really does disappear from the output.
FAKE_SS_PY = """
import sys
ports = set()
for path in ("/proc/net/tcp", "/proc/net/tcp6"):
    try:
        with open(path) as fh:
            next(fh, None)
            for line in fh:
                f = line.split()
                if len(f) > 3 and f[3] == "0A":
                    ports.add(int(f[1].split(":")[1], 16))
    except OSError:
        pass
print("State      Recv-Q     Send-Q        Local Address:Port")
for p in sorted(ports):
    print("LISTEN       0          128               0.0.0.0:%d" % p)
"""


@pytest.fixture()
def vnc_env(tmp_path):
    """Fake TurboVNC/noVNC/websockify plus a sourced copy of shell.sh's defs."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()

    (bin_dir / "fake_xvnc.py").write_text(FAKE_XVNC_PY, encoding="utf-8")
    (bin_dir / "ss").write_text("#!/usr/bin/env python3\n" + FAKE_SS_PY, encoding="utf-8")

    # stdout/stderr are detached, as a real daemonizing vncserver does: leaving
    # them on the command-substitution pipe would both block $(...) and kill the
    # child when the pipe closes.
    (bin_dir / "vncserver").write_text(
        '#!/bin/bash\n'
        'case "$1" in -list) exit 0;; -kill) exit 0;; esac\n'
        'port=""; while [ $# -gt 0 ]; do [ "$1" = "-rfbport" ] && port="$2"; shift; done\n'
        'disp=":7"\n'
        'bash -c "exec -a \'Xvnc ${HOSTNAME}${disp} -rfbport ${port}\' '
        "python3 '%s' ${port}\" >/dev/null 2>&1 &\n" % (bin_dir / "fake_xvnc.py")
        + 'xpid=$!\n'
        'mkdir -p "$HOME/.vnc"; echo "$xpid" > "$HOME/.vnc/${HOSTNAME}${disp}.pid"\n'
        'sleep 1\n'
        'echo "New desktop $HOSTNAME $disp - started on display $HOSTNAME$disp"\n'
        'exit 0\n',
        encoding="utf-8",
    )
    (bin_dir / "novnc_proxy").write_text(
        '#!/bin/bash\nexec -a "novnc_proxy $*" sleep 300\n', encoding="utf-8"
    )
    (bin_dir / "websockify").write_text('#!/bin/bash\nexec sleep 300\n', encoding="utf-8")
    for name in ("vncserver", "novnc_proxy", "websockify", "ss"):
        (bin_dir / name).chmod(0o755)

    text = SHELL_SH.read_text(encoding="utf-8")
    defs = tmp_path / "defs.sh"
    defs.write_text(text[: text.index(HANDOFF_MARKER)], encoding="utf-8")

    home = tmp_path / "home"
    (home / ".vnc").mkdir(parents=True)

    return {"bin": bin_dir, "defs": defs, "home": home, "tmp": tmp_path}


def _start_session(vnc_env, autostart=None, ends_session=None, check_interval="1"):
    """Launch ink_run_vnc_session in a subprocess; return (proc, state)."""
    tmp = vnc_env["tmp"]
    app_path = tmp / "jobdir"
    app_path.mkdir(exist_ok=True)
    driver = tmp / "driver.sh"
    driver.write_text(
        "source '%s' 2>/dev/null\n"
        "otp_start_listener() { :; }\n"
        "otp_stop_listener() { :; }\n"
        "ink_run_vnc_session\n" % vnc_env["defs"],
        encoding="utf-8",
    )
    env = dict(os.environ)
    env.update(
        {
            "PATH": "%s:%s" % (vnc_env["bin"], env["PATH"]),
            "VNC_CMD": str(vnc_env["bin"] / "vncserver"),
            "NOVNC_CMD": str(vnc_env["bin"] / "novnc_proxy"),
            "SS_CMD": str(vnc_env["bin"] / "ss"),
            "HOME": str(vnc_env["home"]),
            "APP_PATH": str(app_path),
            "HOST_FULL_NAME": "localhost",
            "APP_RUN_HOST": "localhost",
            "INK_CHECK_INTERVAL": str(check_interval),
            "INK_INIT_HOURS": "1",
            "INK_MAX_HOURS": "0",
            "INK_VNC_AUTOSTART_WAIT": "1",
        }
    )
    env.pop("INK_VNC_AUTOSTART", None)
    env.pop("INK_VNC_AUTOSTART_ENDS_SESSION", None)
    if autostart is not None:
        env["INK_VNC_AUTOSTART"] = autostart
    if ends_session is not None:
        env["INK_VNC_AUTOSTART_ENDS_SESSION"] = ends_session
    log = open(tmp / "session.log", "w+b")
    proc = subprocess.Popen(["bash", str(driver)], stdout=log, stderr=log, env=env, cwd=str(app_path))
    return proc, log, app_path


def _xvnc_pid(vnc_env):
    pids = list((vnc_env["home"] / ".vnc").glob("*.pid"))
    return int(pids[0].read_text().strip()) if pids else None


def _alive(pid):
    """True if *pid* is a live, non-zombie process.

    Zombies count as dead.  The vscode-dev server container runs python3.12 as
    PID 1, which does not reap orphans, so an already-killed fake Xvnc keeps
    answering ``os.kill(pid, 0)`` forever and would look like leaked residue.
    This mirrors ``_ink_autostart_running`` in shell.sh, which needs the same
    distinction for the opposite reason (a zombie autostart must not keep a
    session alive).
    """
    if not pid:
        return False
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    try:
        stat = Path("/proc/%d/stat" % pid).read_text()
    except OSError:
        return True
    # Field 3 is the state; split after the last ')' because field 2 (comm) may
    # itself contain spaces.
    tail = stat.rsplit(")", 1)[-1].split()
    return not (tail and tail[0] == "Z")


def _teardown(proc, log):
    log.close()
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


def _live_pids_matching(pattern):
    """Non-zombie pids whose cmdline matches *pattern* (see _alive for why
    zombies must be excluded in this container)."""
    out = subprocess.run(
        ["pgrep", "-f", pattern], capture_output=True, text=True
    ).stdout.split()
    return [int(p) for p in out if _alive(int(p))]


def _wait_for_session_ready(log, timeout=40):
    """Wait until startup finished (the noVNC announcement is in the log).

    Signalling earlier is a race against the runner's own startup: the traps are
    installed before vncserver is launched, so a SIGTERM in that window used to be
    absorbed by a cleanup that still had no pids to reap.
    """
    end = time.time() + timeout
    while time.time() < end:
        try:
            if "Starting noVNC proxy on" in Path(log.name).read_text(errors="replace"):
                return True
        except OSError:
            pass
        time.sleep(0.3)
    return False


def _wait_for(predicate, timeout):
    end = time.time() + timeout
    while time.time() < end:
        if predicate():
            return True
        time.sleep(0.3)
    return False


def test_autostart_gets_the_session_display_and_ends_the_session(vnc_env):
    """ENDS_SESSION=1: the GUI exiting tears down the whole session."""
    proc, log, _ = _start_session(
        vnc_env, autostart="echo DISPLAY_IS=$DISPLAY; sleep 2", ends_session="1"
    )
    try:
        xvnc = None
        assert _wait_for(lambda: _xvnc_pid(vnc_env) is not None, 30), "vncserver never started"
        xvnc = _xvnc_pid(vnc_env)
        assert _alive(xvnc), "fake Xvnc died before the session got going"

        # The session must end on its own, shortly after the 2s autostart.
        assert proc.wait(timeout=40) is not None, "session did not end when the GUI exited"

        text = log.name and Path(log.name).read_text(errors="replace")
        assert "DISPLAY_IS=:7" in text, "autostart did not receive the session DISPLAY"
        assert "VNC autostart exited with status 0" in text

        # Nothing may be left behind: Xvnc reaped, no noVNC/websockify stragglers.
        assert _wait_for(lambda: not _alive(xvnc), 15), "Xvnc survived the session (residue)"
        assert not _live_pids_matching("novnc_proxy"), "noVNC proxy survived the session"
    finally:
        _teardown(proc, log)
        subprocess.run(["pkill", "-9", "-f", "fake_xvnc.py"], capture_output=True)


def test_autostart_exit_alone_does_not_end_the_session(vnc_env):
    """Without ENDS_SESSION the desktop outlives the GUI -- existing apps unchanged."""
    proc, log, _ = _start_session(vnc_env, autostart="sleep 2", ends_session=None)
    try:
        assert _wait_for(lambda: _xvnc_pid(vnc_env) is not None, 30)
        xvnc = _xvnc_pid(vnc_env)
        time.sleep(12)  # well past the 2s autostart and several poll intervals
        assert proc.poll() is None, "session ended even though ENDS_SESSION was not set"
        assert _alive(xvnc), "Xvnc was reaped even though the session is still running"
    finally:
        _teardown(proc, log)
        subprocess.run(["pkill", "-9", "-f", "fake_xvnc.py"], capture_output=True)


def test_no_autostart_leaves_the_session_running(vnc_env):
    """The plain vnc/asic path: no hook set, session keeps running."""
    proc, log, _ = _start_session(vnc_env, autostart=None)
    try:
        assert _wait_for(lambda: _xvnc_pid(vnc_env) is not None, 30)
        time.sleep(6)
        assert proc.poll() is None
        assert _alive(_xvnc_pid(vnc_env))
        text = Path(log.name).read_text(errors="replace")
        assert "VNC autostart" not in text
    finally:
        _teardown(proc, log)
        subprocess.run(["pkill", "-9", "-f", "fake_xvnc.py"], capture_output=True)


def test_sliced_sleep_notices_the_exit_before_one_full_interval(vnc_env):
    """Pins the 15s slicing: with a realistic interval the session must still end
    promptly after the GUI quits.

    A single ``sleep ${INK_CHECK_INTERVAL}`` (the pre-fix behaviour) would leave
    the VNC and noVNC running for the whole 45s interval after serena quit; the
    sliced sleep notices it within one 15s step.  The other tests use
    INK_CHECK_INTERVAL=1, where slicing and a single sleep are indistinguishable,
    so this is the case that actually guards the fix.
    """
    proc, log, _ = _start_session(
        vnc_env, autostart="sleep 2", ends_session="1", check_interval="45"
    )
    try:
        assert _wait_for(lambda: _xvnc_pid(vnc_env) is not None, 30), "vncserver never started"
        start = time.time()
        assert proc.wait(timeout=35) is not None, (
            "session did not end within 35s of the GUI exiting -- the sliced "
            "sleep is not in effect (a single 45s sleep would take ~45s)"
        )
        elapsed = time.time() - start
        assert elapsed < 35, elapsed
    finally:
        _teardown(proc, log)
        subprocess.run(["pkill", "-9", "-f", "fake_xvnc.py"], capture_output=True)


def test_session_exits_with_the_autostart_status(vnc_env):
    """A crashing GUI must not look like a clean finish.

    The VNC family used to end in a bare `exit 0`; the code-server family already
    propagates its app's exit code.  With ENDS_SESSION the recorded status is
    read back and used, so condor and the database show the failure.
    """
    proc, log, _ = _start_session(
        vnc_env, autostart="echo about to fail; exit 3", ends_session="1"
    )
    try:
        assert _wait_for(lambda: _xvnc_pid(vnc_env) is not None, 30)
        assert proc.wait(timeout=40) is not None
        assert proc.returncode == 3, "session exited %r, expected the app's 3" % proc.returncode
        text = Path(log.name).read_text(errors="replace")
        assert "VNC autostart exited with status 3" in text
    finally:
        _teardown(proc, log)
        subprocess.run(["pkill", "-9", "-f", "fake_xvnc.py"], capture_output=True)


def test_clean_autostart_exit_still_exits_zero(vnc_env):
    proc, log, _ = _start_session(
        vnc_env, autostart="sleep 1", ends_session="1"
    )
    try:
        assert _wait_for(lambda: _xvnc_pid(vnc_env) is not None, 30)
        assert proc.wait(timeout=40) is not None
        assert proc.returncode == 0, proc.returncode
    finally:
        _teardown(proc, log)
        subprocess.run(["pkill", "-9", "-f", "fake_xvnc.py"], capture_output=True)


def test_xvnc_kill_is_skipped_when_the_pid_file_names_another_process(vnc_env):
    """cleanup() must not kill a process the pid file no longer vouches for.

    TurboVNC hands out the lowest free display number, so a newer session of the
    same user overwrites <host><display>.pid with its own Xvnc pid.  Re-reading
    the file and requiring it to still name OUR pid is what stops a delayed
    cleanup from signalling somebody else's X server.  A stand-in `sleep` plays
    the part of that other process.
    """
    proc, log, _ = _start_session(vnc_env, autostart="sleep 300", ends_session=None)
    sentinel = None
    try:
        assert _wait_for(lambda: _xvnc_pid(vnc_env) is not None, 30)
        assert _wait_for_session_ready(log), "session never finished starting"
        sentinel = subprocess.Popen(["sleep", "300"])
        pidfiles = list((vnc_env["home"] / ".vnc").glob("*.pid"))
        assert pidfiles, "no TurboVNC pid file to reassign"
        pidfiles[0].write_text("%d\n" % sentinel.pid, encoding="utf-8")

        proc.send_signal(signal.SIGTERM)
        proc.wait(timeout=25)
        time.sleep(2)
        assert sentinel.poll() is None, (
            "cleanup killed a process the pid file had been reassigned to"
        )
    finally:
        if sentinel is not None and sentinel.poll() is None:
            sentinel.kill()
        _teardown(proc, log)
        subprocess.run(["pkill", "-9", "-f", "fake_xvnc.py"], capture_output=True)


def test_sigterm_terminates_the_session_and_reaps_xvnc(vnc_env):
    """SIGTERM must end the job, not be absorbed.

    The trap used to be `cleanup EXIT INT TERM`, and a handler that does not exit
    lets bash resume the monitor loop: the session survived a condor eviction
    until the next poll noticed noVNC was gone (up to INK_CHECK_INTERVAL later),
    or forever when the signal landed during startup.  Now TERM exits 143 and the
    EXIT trap performs the teardown once.
    """
    proc, log, _ = _start_session(vnc_env, autostart="sleep 300", ends_session=None)
    try:
        assert _wait_for(lambda: _xvnc_pid(vnc_env) is not None, 30), "vncserver never started"
        assert _wait_for_session_ready(log), "session never finished starting"
        xvnc = _xvnc_pid(vnc_env)

        proc.send_signal(signal.SIGTERM)
        assert proc.wait(timeout=20) is not None, "SIGTERM did not terminate the session"
        assert proc.returncode == 143, "exit status %r does not report SIGTERM" % proc.returncode
        assert _wait_for(lambda: not _alive(xvnc), 15), "Xvnc survived SIGTERM (residue)"
    finally:
        _teardown(proc, log)
        subprocess.run(["pkill", "-9", "-f", "fake_xvnc.py"], capture_output=True)


def _start_idle_session(vnc_env, grace=None):
    """A session already past its deadline whose activity probe always says idle."""
    tmp = vnc_env["tmp"]
    app_path = tmp / "jobdir"
    app_path.mkdir(exist_ok=True)
    driver = tmp / "idle_driver.sh"
    driver.write_text(
        "source '%s' 2>/dev/null\n"
        "otp_start_listener() { :; }\n"
        "otp_stop_listener() { :; }\n"
        "ink_active_vnc() { return 1; }\n"
        "ink_run_vnc_session\n" % vnc_env["defs"],
        encoding="utf-8",
    )
    env = dict(os.environ)
    env.update(
        {
            "PATH": "%s:%s" % (vnc_env["bin"], env["PATH"]),
            "VNC_CMD": str(vnc_env["bin"] / "vncserver"),
            "NOVNC_CMD": str(vnc_env["bin"] / "novnc_proxy"),
            "SS_CMD": str(vnc_env["bin"] / "ss"),
            "HOME": str(vnc_env["home"]),
            "APP_PATH": str(app_path),
            "HOST_FULL_NAME": "localhost",
            "APP_RUN_HOST": "localhost",
            "INK_CHECK_INTERVAL": "1",
            # Deadline already reached at start, so every poll is a real check.
            "INK_INIT_HOURS": "0",
            "INK_MAX_HOURS": "0",
        }
    )
    env.pop("INK_VNC_AUTOSTART", None)
    env.pop("INK_INACTIVE_GRACE", None)
    if grace is not None:
        env["INK_INACTIVE_GRACE"] = grace
    log = open(tmp / "idle_session.log", "w+b")
    proc = subprocess.Popen(["bash", str(driver)], stdout=log, stderr=log, env=env, cwd=str(app_path))
    return proc, log


def test_idle_vnc_is_reaped_only_after_three_consecutive_misses(vnc_env):
    proc, log = _start_idle_session(vnc_env)
    try:
        assert proc.wait(timeout=60) == 0
        text = Path(log.name).read_text(errors="replace")
        assert "已到期且未检测到使用（1/3）" in text
        assert "已到期且未检测到使用（2/3）" in text
        assert "已到期且连续 3 次未检测到使用，正常关闭 VNC。" in text
        # The old single-sample message must be gone.
        assert "已到期且用户不再使用" not in text
    finally:
        _teardown(proc, log)


def test_vnc_inactive_grace_falls_back_to_three_on_garbage(vnc_env):
    proc, log = _start_idle_session(vnc_env, grace="abc")
    try:
        assert proc.wait(timeout=60) == 0
        assert "已到期且连续 3 次未检测到使用" in Path(log.name).read_text(errors="replace")
    finally:
        _teardown(proc, log)
