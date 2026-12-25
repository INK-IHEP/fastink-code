"""Watchdog settings for newly submitted HTCondor jobs."""

from __future__ import annotations

from typing import Dict

from fastink.common.config import get_config


#: Consecutive inactive polls before a renew-while-active app is reaped.
#: Exported explicitly by generate_submit_command (so neither the submitter's
#: login environment nor a jobtype env entry can change it) and also the
#: ``${INK_INACTIVE_GRACE:-3}`` default in apps/shell.sh / apps/jupyter/run.sh.
INACTIVE_GRACE_CHECKS = 3

#: Watchdog variables generate_submit_command owns.  A jobtype.<app>.env entry
#: with one of these names is ignored so it cannot override the resolved settings.
RESERVED_ENV = frozenset({
    "INK_INIT_HOURS", "INK_MAX_HOURS", "INK_CHECK_INTERVAL",
    "INK_ACTIVE_IDLE_SEC", "INK_IDLE_KILL_SEC", "INK_INACTIVE_GRACE",
    "INK_IDLE_TIMEOUT_SEC",
})


def resolve_watchdog_settings(job_type: str) -> Dict[str, int]:
    """Watchdog knobs a newly submitted *job_type* job receives.

    ``init_hours`` falls back to ``job_time.walltime``; ``max_hours`` and
    ``idle_kill_sec`` are 0 when unset (0 = no ceiling / idle recycle off).
    """
    init_hours = int(get_config("job_time", "walltime"))
    check_interval = int(get_config("job_time", "check_interval"))
    active_idle = int(get_config("job_time", "active_idle"))

    app_section = get_config("jobtype", job_type, fallback={}) or {}
    app_htc = app_section.get("htc") or {}
    if app_htc.get("init_hours"):
        init_hours = int(app_htc["init_hours"])

    # Same rule as ink_set_deadlines: only a positive integer is a ceiling.
    max_hours = int(app_htc.get("max_hours") or 0)
    if max_hours < 0:
        max_hours = 0

    # Only these two capped apps support a continuous idle window. In
    # particular, compile and npu share the VS Code launcher but not its policy.
    idle_timeout = 0
    if job_type in {"vscode", "openchamber"} and max_hours:
        idle_timeout = max(0, int(app_htc.get("idle_timeout_sec") or 0))

    return {
        "init_hours": init_hours,
        "max_hours": max_hours,
        "check_interval": check_interval,
        "active_idle": active_idle,
        "idle_kill_sec": int(app_htc.get("idle_kill_sec") or 0),
        "idle_timeout_sec": idle_timeout,
    }
