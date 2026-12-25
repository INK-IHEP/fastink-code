"""Tests for the watchdog settings used by HTCondor jobs."""

from pathlib import Path

import pytest

from fastink.computing import job_lifetime


JOB_TIME = {"walltime": 24, "check_interval": 900, "active_idle": 1800}


@pytest.fixture()
def config(monkeypatch):
    """Pin job_time + a jobtype table; tests fill ``jobtype`` per case."""
    state = {"jobtype": {}}

    def fake_get_config(section=None, option=None, fallback=None, **_kw):
        if section == "job_time":
            return JOB_TIME[option]
        if section == "jobtype":
            return state["jobtype"].get(option, fallback)
        return fallback

    monkeypatch.setattr(job_lifetime, "get_config", fake_get_config)
    return state


def test_resolver_defaults_and_overrides(config):
    assert job_lifetime.resolve_watchdog_settings("vscode") == {
        "init_hours": 24, "max_hours": 0, "check_interval": 900,
        "active_idle": 1800, "idle_kill_sec": 0, "idle_timeout_sec": 0,
    }
    config["jobtype"]["openchamber"] = {"htc": {"init_hours": 168, "idle_kill_sec": 86400}}
    knobs = job_lifetime.resolve_watchdog_settings("openchamber")
    assert (knobs["init_hours"], knobs["max_hours"], knobs["idle_kill_sec"]) == (168, 0, 86400)


@pytest.mark.parametrize("job,maximum,timeout,expected", [
    ("vscode", 168, 86400, 86400), ("openchamber", 168, 86400, 86400),
    ("vscode", 168, -1, 0), ("openchamber", 0, 86400, 0),
    ("compile", 168, 86400, 0), ("npu", 168, 86400, 0),
    ("inkterm", 168, 86400, 0), ("vnc", 168, 86400, 0),
])
def test_idle_timeout_only_applies_to_supported_capped_jobs(config, job, maximum, timeout, expected):
    config["jobtype"][job] = {"htc": {"max_hours": maximum, "idle_timeout_sec": timeout}}
    assert job_lifetime.resolve_watchdog_settings(job)["idle_timeout_sec"] == expected


def test_negative_max_hours_means_no_ceiling_like_the_script(config):
    config["jobtype"]["vnc"] = {"htc": {"max_hours": -1}}
    assert job_lifetime.resolve_watchdog_settings("vnc")["max_hours"] == 0


def test_dsh_really_uses_the_shared_renewing_watchdog():
    run_sh = Path(__file__).resolve().parents[1] / "src/fastink/computing/apps/dsh/run.sh"
    assert 'ink_watchdog "${APP_PID}" "dsh" dsh_active' in run_sh.read_text(encoding="utf-8")
