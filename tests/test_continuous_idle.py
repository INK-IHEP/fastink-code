"""Run both watchdogs through shell.sh's real exec/export boundary."""

import os
import pty
import subprocess
import time
from pathlib import Path

import pytest


APPS = Path(__file__).resolve().parents[1] / "src/fastink/computing/apps"
HOUR = 3600
DAY = 24 * HOUR
POLL = 900


def test_pty_probe_reports_timestamp_for_a_running_terminal_program(tmp_path):
    defs = (APPS / "shell.sh").read_text().split("# -- job working dir --")[0]
    master, slave = pty.openpty()
    try:
        # A child holding a terminal and waiting for input is live even at 0% CPU.
        os.utime(slave, (1, 1))
        with subprocess.Popen(
            ["bash", "-c", "cat; :"], stdin=subprocess.PIPE, stdout=slave,
        ) as proc:
            before = int(time.time())
            result = subprocess.run(
                ["bash", "-c", defs + '\nink_active_pty "$1" timestamp', "_", str(proc.pid)],
                cwd=tmp_path, capture_output=True, text=True, timeout=5,
            )
            assert result.returncode == 0, result.stderr
            assert before <= int(result.stdout) <= int(time.time())
    finally:
        os.close(master)
        os.close(slave)


def _run(tmp_path, job, scenario, *, interval=POLL, timeout=DAY):
    oc = (APPS / "openchamber/run.sh").read_text()
    oc_defs = oc[oc.index("ink_set_deadlines\n"):oc.index("# ---- optional per-site environment")]
    script = tmp_path / "run.sh"
    script.write_text(r"""#!/bin/bash
set -u
declare -F ink_idle_expired ink_sleep_until_poll ink_record_codeserver_activity \
    ink_record_mtime ink_active_pty ink_watchdog ink_set_deadlines >/dev/null || exit 2
job=$1 scenario=$2
start=1000000 tick=1000000
APP_PID=123 APP_PORT=234 DAEMON_PID=456
INK_HEARTBEAT_FILE=$APP_PATH/.ink_heartbeat
NODE_BIN=stop_daemon OPENCHAMBER_BIN=cli.js
OPENCODE_DATA_HOME=$HOME/data
mkdir -p "$OPENCODE_DATA_HOME/tool-output"
date() { echo "$tick"; }
sleep() {
    (( $1 > 0 && tick < start + 170*3600 )) || exit 3
    tick=$((tick + $1))
    # Even a policy that does not probe before 24h must see this file.
    if (( tick - start == 23*3600 )) && [[ "$scenario" == legacy || "$scenario" == slurm ]]; then
        touch -d "@$tick" "$INK_HEARTBEAT_FILE"
    fi
}
ink_renew_krb() {
    if [[ "$scenario" == busy ]] && (( tick >= MAX_DEADLINE )); then exit 6; fi
    if [[ "$scenario" == expired ]] && (( tick - start >= 3600 )); then
        _INK_KRB_RENEW_FAILED=1
    fi
}
ink_krb_ticket_dead() { return 0; }
ink_has_cpu_activity() {
    local elapsed=$((tick - start))
    echo "poll:$elapsed"
    if (( elapsed == 23*3600 )); then
        case "$scenario" in
            heartbeat|transient) touch -d "@$tick" "$INK_HEARTBEAT_FILE" ;;
            db) touch -d "@$tick" "$OPENCODE_DATA_HOME/opencode.db-wal" ;;
            tool) touch -d "@$tick" "$OPENCODE_DATA_HOME/tool-output/task" ;;
        esac
    elif (( elapsed == 23*3600 + 900 )) && [[ "$scenario" == transient ]]; then
        mv "$INK_HEARTBEAT_FILE" "$HOME/old"
    fi
    case "$scenario" in
        cpu) (( elapsed <= 40*3600 )) ;;
        resume) (( elapsed == 86400 )) ;;
        busy) tick=$((tick + 10)); return 0 ;;  # cgroup then pidstat fallback
        during_probe)
            tick=$((tick + 5))
            if (( elapsed == 86400 )); then touch -d "@$tick" "$INK_HEARTBEAT_FILE"; fi
            return 1 ;;
        *) return 1 ;;
    esac
}
ink_active_pty() {
    [[ "$scenario" == terminal && "$2" == timestamp ]] || return 1
    if (( tick - start >= 23*3600 )); then echo "$((start + 23*3600))"; else return 1; fi
}
kill() {
    case "$1" in
        -0) return 0 ;;
        -TERM) echo "stop:$((tick - start)):$2" ;;
        *) exit 4 ;;
    esac
}
case "$scenario" in
    stale) touch -d "@$((start - 1))" "$INK_HEARTBEAT_FILE" ;;
    future) touch -d "@$((start + 1000000))" "$INK_HEARTBEAT_FILE" ;;
    legacy) INK_IDLE_KILL_SEC=86400 ;;
    slurm) SLURM_JOB_ID=9 ;;
esac
if [[ "$job" == vscode ]]; then
    ink_set_deadlines
    ink_watchdog "$APP_PID" VSCode ink_active_codeserver
    exit $?
fi
""" + oc_defs + r"""
openchamber_listening() { [[ "$DAEMON_PID" == 456 ]]; }
timeout() { shift; "$@"; }
stop_daemon() {
    [[ "$*" == "cli.js stop --port 234" ]] || exit 5
    echo "stop:$((tick - start)):$DAEMON_PID"
    DAEMON_PID=""
}
monitor_openchamber
""")
    script.chmod(0o700)
    result = subprocess.run(
        ["bash", str(APPS / "shell.sh"), job, scenario],
        env={
            "HOME": str(tmp_path), "PATH": os.environ["PATH"],
            "INK_INIT_HOURS": "24", "INK_MAX_HOURS": "168",
            "INK_CHECK_INTERVAL": str(interval), "INK_IDLE_TIMEOUT_SEC": str(timeout),
        },
        cwd=tmp_path, capture_output=True, text=True, timeout=30,
    )
    assert result.returncode == 0, result.stderr
    assert "command not found" not in result.stderr
    return result.stdout.splitlines()


@pytest.mark.parametrize("job", ["vscode", "openchamber"])
@pytest.mark.parametrize("scenario,expected", [
    ("idle", DAY), ("heartbeat", 47 * HOUR), ("transient", 47 * HOUR),
    ("cpu", 64 * HOUR), ("resume", 2 * DAY), ("during_probe", 2 * DAY + 5),
])
def test_continuous_idle_window(tmp_path, job, scenario, expected):
    lines = _run(tmp_path, job, scenario)
    polls = [int(s.split(":")[1]) for s in lines if s.startswith("poll:")]
    assert polls == list(range(0, expected + 1, POLL))
    pid = 123 if job == "vscode" else 456
    assert lines[-1] == f"stop:{expected}:{pid}"


@pytest.mark.parametrize("job", ["vscode", "openchamber"])
def test_busy_job_respects_absolute_cap_between_polls(tmp_path, job):
    # After the 24h initial deadline the final regular poll lands 8s
    # before the cap, too late to start a 5s sample plus a 5s fallback.
    lines = _run(tmp_path, job, "busy", interval=9257)
    assert "poll:0" in lines and f"poll:{DAY}" in lines
    assert f"poll:{7 * DAY - 8}" not in lines
    assert lines[-1].startswith(f"stop:{7 * DAY}:")


@pytest.mark.parametrize("job,scenario,expected", [
    ("vscode", "terminal", 47 * HOUR),
    ("openchamber", "db", 47 * HOUR),
    ("openchamber", "tool", 47 * HOUR),
    ("openchamber", "stale", DAY),
    ("vscode", "future", DAY),
    ("openchamber", "legacy", DAY),
    ("openchamber", "slurm", DAY),
    ("vscode", "slurm", DAY + 2 * HOUR),
    ("vscode", "expired", HOUR),
    ("openchamber", "expired", DAY),
])
def test_app_signals_and_compatibility(tmp_path, job, scenario, expected):
    lines = _run(tmp_path, job, scenario, interval=HOUR)
    assert lines[-1].startswith(f"stop:{expected}:")


@pytest.mark.parametrize("job", ["vscode", "openchamber"])
def test_disabled_policy_still_waits_for_three_misses(tmp_path, job):
    lines = _run(tmp_path, job, "idle", timeout=0)
    assert "poll:0" not in lines
    assert lines[-1].startswith(f"stop:{DAY + 2 * POLL}:")
