"""Exercise the OpenChamber watchdog with a deterministic clock."""

import subprocess
from pathlib import Path

import pytest


APPS = Path(__file__).resolve().parents[1] / "src/fastink/computing/apps"


@pytest.mark.parametrize("scenario,status,stop", [
    ("ready", 0, False),
    ("missing_listener", 1, True),
    ("timeout", 1, False),
    ("failed_after_registering", 1, True),
    ("concurrent_listener", 1, False),
])
def test_launch_does_not_retry_after_success_or_uncertain_failure(tmp_path, scenario, status, stop):
    runner = (APPS / "openchamber/run.sh").read_text()
    start = runner.index("MAX_START_ATTEMPTS=3")
    end = runner.index('echo "[INK] OpenChamber Express started', start)
    result = subprocess.run(
        [
            "bash", "-c",
            r"""
            OPENCHAMBER_DATA_DIR=$1 APP_PORT=12345 APP_PASSWD=test
            NODE_BIN=fake_node OPENCHAMBER_BIN=cli.js OPENCODE_BINARY=opencode
            mkdir -p "$OPENCHAMBER_DATA_DIR/run"
            fake_node() {
                echo "$*"
                if [[ "$2" == stop ]]; then return; fi
                if [[ "$scenario" == timeout ]]; then return 124; fi
                printf 321 > "$OPENCHAMBER_DATA_DIR/run/openchamber-$APP_PORT.pid"
                case "$scenario" in
                    failed_after_registering) printf '{"uiPassword":"test"}' ;;
                    concurrent_listener) printf '{"uiPassword":"different"}' ;;
                    *) return 0 ;;
                esac > "$OPENCHAMBER_DATA_DIR/run/openchamber-$APP_PORT.json"
                return 1
            }
            openchamber_listening() {
                (( probes += 1 ))
                [[ "$DAEMON_PID" == 321 ]] &&
                    { [[ "$scenario" == ready && "$probes" -ge 3 ]] ||
                      [[ "$scenario" == failed_after_registering || "$scenario" == concurrent_listener ]]; }
            }
            probes=0
            sleep() { :; }
            get_free_port() { echo 12346; }
            write_login_info() { echo "unexpected port change"; }
            timeout() {
                [[ "$1" == --kill-after=5s && "$2" == 45s ]] || exit 9
                shift 2
                "$@"
            }
            """ + "scenario=$2\n" + runner[start:end],
            "_", str(tmp_path), scenario,
        ],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.stdout.count("cli.js serve") == 1
    assert "unexpected port change" not in result.stdout
    assert result.returncode == status
    assert ("cli.js stop --port 12345" in result.stdout) is stop


@pytest.fixture
def watchdog_script(tmp_path):
    launcher = (APPS / "shell.sh").read_text()
    launcher = launcher[launcher.index("ink_set_deadlines() {"):]
    launcher = launcher[:launcher.index("# -- job working dir --")]
    launcher = launcher[:launcher.index("export -f ink_pick_system_python")]
    app = (APPS / "openchamber/run.sh").read_text()
    app = app[app.index("is_active() {"):app.index("# ---- optional per-site environment ----")]
    script = tmp_path / "watchdog.sh"
    script.write_text(launcher + app)
    return script


def _monitor(script, samples, *, initial=1, maximum=2, idle_kill=0,
             ticket_expires=None, probe_seconds=0, interval=900,
             listener_pid=321, stops=True):
    result = subprocess.run(
        [
            "bash", "-c",
            r"""
            source "$1"
            declare -F is_active monitor_openchamber ink_set_deadlines >/dev/null || exit 1
            samples=$2 INK_INIT_HOURS=$3 INK_MAX_HOURS=$4 IDLE_KILL=$5 expires=$6 probe_seconds=$7
            tick=10000
            start=$tick
            APP_PORT=12345 DAEMON_PID=321
            NODE_BIN=stop_app OPENCHAMBER_BIN=cli.js
            INK_CHECK_INTERVAL=$8
            unset INK_INACTIVE_GRACE _INK_KRB_RENEW_FAILED
            date() { echo "$tick"; }
            sleep() { tick=$((tick + $1)); }
            ink_renew_krb() {
                if [[ -n "$expires" ]] && (( tick - start >= expires )); then
                    _INK_KRB_RENEW_FAILED=1
                fi
            }
            ink_krb_ticket_dead() { return 0; }
            ss() {
                [[ "$*" == "-Hltnp sport = :12345" ]] || return 2
                if [[ -n "$listener_pid" ]]; then
                    echo "LISTEN 0 128 0.0.0.0:12345 0.0.0.0:* users:((\"node\",pid=$listener_pid,fd=1))"
                fi
            }
            listener_pid=$9 stops=${10}
            is_active() {
                echo "sample:$((tick - start))"
                [[ "${samples:0:1}" == 1 ]]
                active=$?
                if (( ${#samples} > 1 )); then samples=${samples:1}; fi
                tick=$((tick + probe_seconds))
                return "$active"
            }
            timeout() {
                [[ "$1" == "45s" ]] || return 2
                shift
                "$@"
            }
            stop_app() {
                echo "stop:$((tick - start)):$*"
                if [[ "$stops" == yes ]]; then listener_pid=""; fi
            }
            ink_set_deadlines
            monitor_openchamber
            """,
            "_", str(script), samples, str(initial), str(maximum), str(idle_kill),
            "" if ticket_expires is None else str(ticket_expires), str(probe_seconds),
            str(interval), str(listener_pid), "yes" if stops else "no",
        ],
        capture_output=True,
        text=True,
        timeout=10,
    )
    if listener_pid != 321 or not stops:
        assert result.returncode == 1
    else:
        result.check_returncode()
    if not stops:
        assert "Failed to stop OpenChamber" in result.stderr
    return result.stdout.splitlines()


def test_initial_window_and_three_inactive_checks(watchdog_script):
    output = _monitor(watchdog_script, "0")
    assert [line for line in output if line.startswith("sample:")] == [
        "sample:3600", "sample:4500", "sample:5400",
    ]
    assert output[-1] == "stop:5400:cli.js stop --port 12345"


def test_first_check_runs_at_initial_deadline_between_regular_polls(watchdog_script):
    output = _monitor(watchdog_script, "0", interval=1000)
    assert [line for line in output if line.startswith("sample:")] == [
        "sample:3600", "sample:4600", "sample:5600",
    ]


def test_activity_resets_previous_misses(watchdog_script):
    output = _monitor(watchdog_script, "001000", maximum=4)
    assert sum("(1/3)" in line for line in output) == 2
    assert output[-1] == "stop:8100:cli.js stop --port 12345"


@pytest.mark.parametrize("ticket_expires", [None, 1800])
def test_ceiling_stops_even_if_active_and_ticket_failure_does_not_shorten_it(watchdog_script, ticket_expires):
    output = _monitor(watchdog_script, "1", ticket_expires=ticket_expires)
    assert "sample:6300" in output
    assert "sample:7200" not in output
    assert output[-1] == "stop:7200:cli.js stop --port 12345"


def test_activity_probe_does_not_add_to_the_poll_interval(watchdog_script):
    output = _monitor(watchdog_script, "1", probe_seconds=5, interval=1000)
    assert [line for line in output if line.startswith("sample:")] == [
        "sample:3600", "sample:4600", "sample:5600", "sample:6600",
    ]
    assert output[-1] == "stop:7200:cli.js stop --port 12345"


def test_other_listener_does_not_keep_job_alive(watchdog_script):
    output = _monitor(watchdog_script, "1", listener_pid=3210)
    assert output == ["[INK] Daemon port 12345 gone, exiting."]


def test_watchdog_reports_failure_when_daemon_keeps_listening(watchdog_script):
    output = _monitor(watchdog_script, "0", stops=False)
    assert output[-1] == "stop:5400:cli.js stop --port 12345"


@pytest.mark.parametrize(("maximum", "idle_kill"), [(2, 86400), (0, 0)])
def test_legacy_configuration_keeps_fixed_deadline(watchdog_script, maximum, idle_kill):
    output = _monitor(watchdog_script, "1", maximum=maximum, idle_kill=idle_kill)
    assert output[-1] == "stop:3600:cli.js stop --port 12345"


def test_legacy_idle_configuration_stops_before_fixed_deadline(watchdog_script):
    output = _monitor(watchdog_script, "10", idle_kill=300)
    assert "[INK] No interaction for 5min, stopping (idle-kill)." in output
    assert output[-1] == "stop:900:cli.js stop --port 12345"


def test_tool_write_during_expiry_scan_counts(watchdog_script, tmp_path):
    subprocess.run(
        ["bash", "-c", r"""
        source "$1"
        HOME=$2 APP_PATH=$2 OPENCODE_DATA_HOME="$2/data"
        LAST_ACTIVE=1000 IDLE_TIMEOUT=86400 DEADLINE=87400 MAX_DEADLINE=100000
        mkdir -p "$OPENCODE_DATA_HOME/tool-output"
        touch "$OPENCODE_DATA_HOME/tool-output/task"
        date() { if [[ -e "$HOME/write" ]]; then echo 87401; else echo 87400; fi; }
        stat() { touch "$HOME/write"; echo 87401; }
        ink_has_cpu_activity() { return 1; }
        if ink_idle_expired openchamber_record_activity; then exit 1; fi
        [[ "$LAST_ACTIVE" == 87401 ]]
        """, "_", str(watchdog_script), str(tmp_path)],
        check=True,
        timeout=10,
    )


@pytest.mark.parametrize("signal", ["file", "heartbeat", "cpu", "stale"])
def test_activity_probe_uses_configured_window(watchdog_script, tmp_path, signal):
    subprocess.run(
        [
            "bash", "-c",
            r"""
            source "$1"
            HOME=$2 APP_PATH=$2 OPENCODE_DATA_HOME="" ACTIVITY_WINDOW=1800 LAST_ACTIVE=0 IDLE_KILL=0
            mkdir -p "$HOME/.local/share/opencode"
            date() { echo 10000; }
            signal=$3
            ink_has_cpu_activity() { [[ "$signal" == cpu ]]; }
            case "$signal" in
                file) touch -d @8201 "$HOME/.local/share/opencode/opencode.db-wal" ;;
                heartbeat) touch -d @8201 "$APP_PATH/.ink_heartbeat" ;;
                stale) touch -d @8200 "$APP_PATH/.ink_heartbeat" ;;
            esac
            declare -F is_active >/dev/null || exit 2
            if is_active; then [[ "$signal" != stale ]]; else [[ "$signal" == stale ]]; fi
            """,
            "_", str(watchdog_script), str(tmp_path), signal,
        ],
        check=True,
        timeout=10,
    )
