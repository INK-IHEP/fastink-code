"""Jupyter's watchdog reaps only after INK_INACTIVE_GRACE consecutive misses.

Same rule as shell.sh's ink_watchdog (used by the code-server family and dsh)
and the VNC monitor loop: an activity probe is a point-in-time sample, so one
idle sample between two bursts of work must not close the session.  The
watchdog() function is extracted from jupyter/run.sh and driven in bash with a
scripted is_active.
"""

import subprocess
import time
from pathlib import Path

RUN_SH = (
    Path(__file__).resolve().parents[1]
    / "src" / "fastink" / "computing" / "apps" / "jupyter" / "run.sh"
)


def _watchdog_fn():
    lines = RUN_SH.read_text(encoding="utf-8").splitlines()
    start = lines.index("watchdog() {")
    end = next(i for i in range(start, len(lines)) if lines[i] == "}")
    return "\n".join(lines[start : end + 1])


def _drive(tmp_path, samples, grace=None, past_ceiling=False):
    """Run watchdog against a sleeping 'jupyter' with scripted is_active.

    *samples* is a string of 1 (active) / 0 (idle), consumed one per poll; the
    last value repeats.  Returns (stdout, app_alive_after).
    """
    seq = tmp_path / "seq"
    seq.write_text(samples, encoding="utf-8")
    grace_line = "export INK_INACTIVE_GRACE=%s\n" % grace if grace is not None else "unset INK_INACTIVE_GRACE\n"
    script = (
        "INK_CHECK_INTERVAL=0.1\n"
        "INK_MAX_HOURS=0\n"
        "DEADLINE=0\n"
        + grace_line
        + ("ink_past_ceiling() { return 0; }\n" if past_ceiling else "")
        + "N=0\n"
        "is_active() {\n"
        "  local s; s=$(cat '%s'); local c=${s:$N:1}; [ -z \"$c\" ] && c=${s: -1}\n"
        "  N=$((N+1)); [ \"$c\" = 1 ]\n"
        "}\n" % seq
        + _watchdog_fn()
        + "\nsleep 30 & APP=$!\n"
        "watchdog $APP\n"
        # The killed sleep is our unreaped child, so `kill -0` would still see
        # its zombie; its exit status says whether the watchdog sent SIGTERM (143)
        # or the SIGKILL safety net had to (137).
        "kill -0 $APP 2>/dev/null && ( sleep 3; kill -9 $APP 2>/dev/null ) >/dev/null 2>&1 &\n"
        "wait $APP; [ $? -eq 143 ] && echo APP_DEAD || echo APP_ALIVE\n"
    )
    out = subprocess.run(["bash", "-c", script], capture_output=True, text=True, timeout=30)
    return out.stdout


def test_three_consecutive_misses_close_jupyter(tmp_path):
    out = _drive(tmp_path, "0")
    assert "已到期且未检测到使用（1/3）" in out
    assert "已到期且未检测到使用（2/3）" in out
    assert "已到期且连续 3 次未检测到使用，正常关闭 Jupyter。" in out
    assert out.strip().endswith("APP_DEAD")


def test_activity_resets_the_miss_counter(tmp_path):
    # Two misses, then activity, then idle for good: needs three fresh misses.
    out = _drive(tmp_path, "0010")
    assert "活跃度恢复（此前连续 2 次未检测到）" in out
    closing = out.index("连续 3 次未检测到使用")
    assert out[:closing].count("（1/3）") == 2
    assert out.strip().endswith("APP_DEAD")


def test_invalid_grace_falls_back_to_three(tmp_path):
    out = _drive(tmp_path, "0", grace="0")
    assert "连续 3 次未检测到使用" in out


def test_ceiling_closes_before_the_grace_runs_out(tmp_path):
    # The runtime cap is absolute: past max_hours the job closes on the first
    # poll even though the user is active and no miss was counted.
    out = _drive(tmp_path, "1", past_ceiling=True)
    assert "已达运行时长上限" in out
    assert "（1/3）" not in out
    assert out.strip().endswith("APP_DEAD")
