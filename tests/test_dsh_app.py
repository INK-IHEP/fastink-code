"""DeepSeek Harness (dsh) JobApp + run.sh contract.

Runs against the real fastink tree; only the app's platform/helper seams are
patched so the suite stays offline and independent of the site plugin.
"""

import asyncio
import json
import re
import shutil
import stat
import subprocess
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from fastink.computing.apps import dsh as app_module
from fastink.computing.apps import registry
from fastink.computing.apps.dsh import DshApp

APP_DIR = Path(__file__).parents[1] / "src" / "fastink" / "computing" / "apps" / "dsh"
RUN_SH = APP_DIR / "run.sh"

APP = DshApp()

helpers = SimpleNamespace(
    read_login_info=AsyncMock(
        return_value=(None, {"HOST": "wn01", "PORT": "51234", "TOKEN": "tok-123"})
    ),
    parse_info=lambda info, key: info.get(key),
    get_nginx_node=MagicMock(return_value="https://ink.example/"),
    http_500=MagicMock(side_effect=lambda message: RuntimeError(message)),
    change_uid_to_username=MagicMock(return_value="alice"),
)


@pytest.fixture(autouse=True)
def _stub_site_seams(monkeypatch):
    """Keep the app's helper and platform seams deterministic and offline."""
    helpers.read_login_info.return_value = (
        None, {"HOST": "wn01", "PORT": "51234", "TOKEN": "tok-123"},
    )
    helpers.get_nginx_node.return_value = "https://ink.example/"
    for name in ("read_login_info", "parse_info", "get_nginx_node",
                 "http_500", "change_uid_to_username"):
        monkeypatch.setattr(app_module.H, name, getattr(helpers, name))
    # prepare_submit asks the platform for the user's AI key; the default hook
    # returns None, but patching it keeps a site plugin off the network.
    monkeypatch.setattr(
        "fastink.auth.platform_api.get_user_api_key", AsyncMock(return_value=None)
    )



def test_registered_under_dsh():
    registry.discover()
    app = registry.get("dsh")
    assert isinstance(app, DshApp)
    assert app.connect_type == "dsh"
    # run.sh prints this itself, so the keyword must not depend on dsh's wording.
    assert "dsh harness listening on" in app.start_keywords
    # Core owns the path-routing snippet now (rendered as nginx/locations/dsh.conf).
    assert app.nginx_template == "nginx.location.conf"


def test_connect_builds_path_url_with_token():
    app = APP
    result = asyncio.run(app.connect(job_id=42, uid=1000, cluster_id="htc"))

    assert result.host == "wn01"
    assert result.port == "51234"
    assert result.token == "tok-123"
    assert result.url == "https://ink.example/dsh/wn01/51234/alice/?token=tok-123"
    # dsh has no password; a passwd here would make the proxy inject Basic Auth.
    assert result.passwd is None


# ---------------------------------------------------------------- run.sh

def test_connect_percent_encodes_the_token():
    helpers.read_login_info.return_value = (
        None,
        {"HOST": "wn01", "PORT": "51234", "TOKEN": "a+b/c=d%f"},
    )
    try:
        app = APP
        result = asyncio.run(app.connect(job_id=7, uid=1000, cluster_id="htc"))
        assert result.url.endswith("/?token=a%2Bb%2Fc%3Dd%25f")
    finally:
        helpers.read_login_info.return_value = (
            None,
            {"HOST": "wn01", "PORT": "51234", "TOKEN": "tok-123"},
        )


def test_public_origin_keeps_a_port_on_the_site_root():
    # computing.nginx_node is the public site root and keeps its port.
    helpers.get_nginx_node.return_value = "https://ink.example:8443/"
    try:
        assert APP._public_origin() == "https://ink.example:8443"
    finally:
        helpers.get_nginx_node.return_value = "https://ink.example/"


def _patch_config(monkeypatch, **values):
    """Answer get_config from a dict; anything unset falls back to the default."""
    monkeypatch.setattr(
        app_module,
        "get_config",
        lambda section, key, fallback=None, **kwargs: values.get(key, fallback),
    )


def test_connect_keeps_legacy_jobs_on_the_path_route(monkeypatch):
    """A job without a recorded PUBLIC_URL started before the port entry
    existed; re-pointing it at :8448 would break dsh's Host fence."""
    _patch_config(monkeypatch, dsh_proxy_port=8448)
    result = asyncio.run(APP.connect(job_id=1, uid=1000, cluster_id="htc"))
    assert result.url == "https://ink.example/dsh/wn01/51234/alice/?token=tok-123"


def test_prepare_submit_replaces_a_site_root_port(monkeypatch):
    _patch_config(monkeypatch, dsh_proxy_port=8448)
    helpers.get_nginx_node.return_value = "https://ink.example:8001/"
    try:
        args = asyncio.run(
            APP.prepare_submit(username="alice", uid=1000, job_dir="/job")
        ).split()
        assert args[1] == "https://ink.example:8448"
    finally:
        helpers.get_nginx_node.return_value = "https://ink.example/"


def test_connect_uses_the_entry_recorded_by_the_job(monkeypatch):
    """Flipping computing.dsh_proxy_port must not re-point a running job: dsh
    only accepts the authority it was started with."""
    _patch_config(monkeypatch, dsh_proxy_port=8448)
    helpers.read_login_info.return_value = (
        None,
        {
            "HOST": "wn01", "PORT": "51234", "TOKEN": "tok-123",
            "PUBLIC_URL": "https://ink.example:8448/",
        },
    )
    result = asyncio.run(APP.connect(job_id=1, uid=1000, cluster_id="htc"))
    # A root-shaped record must survive verbatim: rebuilding it from config
    # would keep this green while the port entry silently broke in production.
    assert result.url == "https://ink.example:8448/?token=tok-123"


def test_prepare_submit_marks_the_root_route(monkeypatch):
    # $4 tells run.sh to build --public-url from <origin>/ (origin carries the
    # proxy port), not from the path segments.
    _patch_config(monkeypatch, dsh_proxy_port=8448)
    args = asyncio.run(
        APP.prepare_submit(username="alice", uid=1000, job_dir="/job")
    ).split()
    assert args[0] == "$(ClusterId)"
    assert args[1] == "https://ink.example:8448"
    assert args[3] == "root"


def test_prepare_submit_keeps_the_path_route(monkeypatch):
    _patch_config(monkeypatch, dsh_proxy_port=0)
    args = asyncio.run(
        APP.prepare_submit(username="alice", uid=1000, job_dir="/job")
    ).split()
    assert args[1] == "https://ink.example"
    assert args[3] == "path"


def test_prepare_submit_requires_the_site_origin():
    helpers.get_nginx_node.return_value = ""
    try:
        app = APP
        try:
            asyncio.run(app.prepare_submit(username="alice", uid=1000, job_dir="/job"))
        except RuntimeError as exc:
            assert "nginx_node" in str(exc)
        else:  # pragma: no cover - the guard must fire
            raise AssertionError("prepare_submit accepted an empty origin")
    finally:
        helpers.get_nginx_node.return_value = "https://ink.example/"


def _e2e(tmp_path, *, ss_listens: bool, ss_addr: str | None = None, hold_lock: bool = False,
         ss_broken: bool = False, ink_root_empty: bool = False, ss_addr_prefix: str = "",
         hang: bool = False, async_run: bool = False, retry_once: bool = False,
         ai_base: str = "https://aiapi.ihep.ac.cn/apiv2",
         ai_handoff: str | None = None, home_env: str | None = None,
         managed_pnpm_version: str | None = None,
         pnpm_on_path: bool = True, dsh_home: str | None = None,
         origin: str = "https://ink.example", route: str | None = None,
         dsh_version: str = "0.2.2-rc.5",
         stale_plugin: tuple[str, str] | dict[str, str] | None = None,
         plugin_fail: bool = False, bump_marker: str | None = None):
    ink = tmp_path / "ink" / ".ink"
    job = ink / "Jobs" / "htc" / "dsh-1"
    job.mkdir(parents=True)
    if ai_handoff:
        (job / ".dsh-env").write_text(ai_handoff)
    shutil.copy(RUN_SH, job / "run.sh")
    (job / "run.sh").chmod(0o755)

    home = tmp_path / "home"
    home.mkdir(exist_ok=True)
    if dsh_home == "dir":
        (home / ".dsh").mkdir()
    elif dsh_home == "link":
        target = tmp_path / "scratch" / ".ink" / "dsh"
        target.mkdir(parents=True)
        (home / ".dsh").symlink_to(target)
    if home_env is not None:
        (home / ".dsh").mkdir(exist_ok=True)
        (home / ".dsh" / ".env").write_text(home_env)
    if stale_plugin is not None:
        profile = home / ".dsh" / "profiles" / "web"
        profile.mkdir(parents=True, exist_ok=True)
        deps = stale_plugin if isinstance(stale_plugin, dict) else {stale_plugin[0]: stale_plugin[1]}
        (profile / "package.json").write_text(
            json.dumps({"name": "dsh-profile-web", "dependencies": deps})
        )
        if bump_marker is not None:
            (profile / ".ink-bumped").write_text(bump_marker)
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    args_out = tmp_path / "dsh-args"
    env_out = tmp_path / "dsh-env.json"
    addr_out = tmp_path / "dsh-addr"
    fake = bin_dir / "dsh"
    if hang:
        # Never reports a banner: the script stays in its wait loop. Still
        # answers the profile-init call so run.sh gets past it.
        fake.write_text(
            "#!/bin/bash\n"
            'case "$*" in\n'
            "  *--dump-config*)\n"
            '    mkdir -p "$HOME/.dsh/profiles/web"\n'
            '    [ -f "$HOME/.dsh/profiles/web/cordis.patch.yml" ] || echo "[]" > "$HOME/.dsh/profiles/web/cordis.patch.yml"\n'
            "    exit 0;;\n"
            "esac\n"
            "sleep 30\n"
        )
        fake.chmod(0o755)
    else:
        # Binds the --host it is given, on an OS-assigned port, and reports where.
        fake.write_text(
            "#!/usr/bin/env python3\n"
            "import json, os, socket, sys, time\n"
            'args = sys.argv[1:]\n'
            'if "--version" in args:\n'
            '    print(os.environ.get("FAKE_DSH_VERSION", "0.2.2-rc.5"))\n'
            "    sys.exit(0)\n"
            'if "plugin" in args:\n'
            '    open(os.environ["PLUGIN_OUT"], "a").write(" ".join(args) + "\\n")\n'
            '    sys.exit(1 if os.environ.get("FAKE_PLUGIN_FAIL") else 0)\n'
            'if "--dump-config" in args:\n'
            '    home = os.path.join(os.environ.get("HOME", ""), ".dsh")\n'
            '    os.makedirs(os.path.join(home, "profiles", "web"), exist_ok=True)\n'
            '    patch = os.path.join(home, "profiles", "web", "cordis.patch.yml")\n'
            '    if not os.path.exists(patch):\n'
            '        open(patch, "w").write("[]\\n")\n'
            '    sys.exit(0)\n'
            'open(os.environ["ARGS_OUT"], "w").write(" ".join(args))\n'
            'open(os.environ["ENV_OUT"], "w").write(json.dumps({k: v for k, v in os.environ.items()'
            ' if k in ("XDG_DATA_HOME", "XDG_CACHE_HOME", "npm_config_cache", "npm_config_store_dir", "DSHW_TRUSTED_HOSTS")}))\n'
            'host = args[args.index("--host") + 1]\n'
            'port = int(args[args.index("--port") + 1])\n'
            'public = args[args.index("--public-url") + 1]\n'
            "s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)\n"
            "s.bind((host, port)); s.listen(5)\n"
            'open(os.environ["ADDR_OUT"], "w").write("%s:%d" % (host, port))\n'
            'print("dsh web: %s?token=TOK-abc_1" % public, flush=True)\n'
            "time.sleep(3)\n"
        )
        fake.chmod(0o755)

    # ss replacement: reports the address the fake dsh actually bound.
    # A pnpm on PATH keeps run.sh from trying to install one for real.  With
    # managed_pnpm_version set, emulate a pnpm we installed earlier instead:
    # no pnpm on PATH, a fake npm to record an install, and $HOME/.dsh in place.
    if pnpm_on_path and managed_pnpm_version is None:
        fake_pnpm = bin_dir / "pnpm"
        fake_pnpm.write_text("#!/bin/bash\nexit 0\n")
        fake_pnpm.chmod(0o755)
    if managed_pnpm_version is not None:
        managed = home / ".dsh" / ".pnpm" / "node_modules" / ".bin" / "pnpm"
        managed.parent.mkdir(parents=True)
        managed.write_text(f"#!/bin/bash\necho {managed_pnpm_version}\n")
        managed.chmod(0o755)
    if managed_pnpm_version is not None or not pnpm_on_path:
        fake_npm = bin_dir / "npm"
        fake_npm.write_text('#!/bin/bash\nprintf "%s\\n" "$@" >> "${HOME}/npm-args"\n')
        fake_npm.chmod(0o755)

    # The preflight would otherwise reach the real HEP AI endpoint with the
    # fake key; pin it to 200 and keep the suite offline.
    fake_curl = bin_dir / "curl"
    fake_curl.write_text(
        "#!/bin/bash\n"
        'printf "%s\\n" "$@" >> "${HOME}/curl-args"\n'
        "printf 200\n"
    )
    fake_curl.chmod(0o755)

    fake_ss = bin_dir / "ss"
    if ss_broken:
        fake_ss.write_text('#!/bin/bash\nexit 1\n')
    elif ss_listens:
        if ss_addr:
            # Same port, different address: isolates the guard's IP check.
            fake_ss.write_text(
                '#!/bin/bash\n'
                '[ -f "$ADDR_OUT" ] || exit 0\n'
                'echo "LISTEN 0 511 %s:${ADDR_OUT##*:} 0.0.0.0:*"\n' % ss_addr
            )
        elif ss_addr_prefix:
            # Same port, and the bound IP as a *prefix* of the reported one:
            # a substring match would wrongly accept this.
            fake_ss.write_text(
                '#!/bin/bash\n'
                '[ -f "$ADDR_OUT" ] || exit 0\n'
                'echo "LISTEN 0 511 %s${ADDR_OUT} 0.0.0.0:*"\n' % ss_addr_prefix
            )
        else:
            fake_ss.write_text('#!/bin/bash\n[ -f "$ADDR_OUT" ] && echo "LISTEN 0 511 $(cat "$ADDR_OUT") 0.0.0.0:*"\nexit 0\n')
    else:
        fake_ss.write_text('#!/bin/bash\nexit 0\n')
    fake_ss.chmod(0o755)

    busy_sock = None
    busy_port = 0
    if retry_once:
        import socket

        # occupy a port on every interface so the first attempt cannot bind
        busy_sock = socket.socket()
        busy_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        busy_sock.bind(("0.0.0.0", 0))
        busy_sock.listen(1)
        busy_port = busy_sock.getsockname()[1]
        (tmp_path / "busy-port").write_text(str(busy_port))

    stubs = tmp_path / "stubs.sh"
    ink_value = "" if ink_root_empty else str(ink)
    stubs.write_text(
        f'ink_ink_root() {{ echo "{ink_value}"; }}\n'
        'ink_set_deadlines() { DEADLINE=$(( $(date +%s) + 60 )); }\n'
        'ink_watchdog() { :; }\n'
        'get_free_port() {\n'
        '  if [ -n "${COUNT_FILE:-}" ]; then\n'
        '    n=$(cat "$COUNT_FILE" 2>/dev/null || echo 0); n=$((n+1)); echo "$n" > "$COUNT_FILE"\n'
        '    if [ "$n" -eq 1 ]; then echo '"${busy_port}"'; return 0; fi\n'
        '  fi\n'
        '  python3 -c \'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); '
        'print(s.getsockname()[1]); s.close()\'\n'
        '}\n'
        'export -f ink_ink_root ink_set_deadlines ink_watchdog get_free_port\n'
    )

    lock_proc = None
    if hold_lock:
        target = ink / "dsh"
        target.mkdir(parents=True, exist_ok=True)
        (home / ".dsh").symlink_to(target)
        lock_proc = subprocess.Popen(
            ["flock", "-n", str(target / ".fastink-instance.lock"), "sleep", "10"]
        )
        time.sleep(0.3)

    env = {
        "PATH": f"{bin_dir}:/usr/bin:/bin",
        "HOME": str(home),
        "APP_PATH": str(job),
        "INK_INIT_HOURS": "1",
        "COUNT_FILE": str(tmp_path / "port-count") if retry_once else "",
        "DSH_BIN": str(fake),
        "SS_CMD": str(fake_ss),
        "ARGS_OUT": str(args_out),
        "ENV_OUT": str(env_out),
        "ADDR_OUT": str(addr_out),
        "FAKE_DSH_VERSION": dsh_version,
        "FAKE_PLUGIN_FAIL": "1" if plugin_fail else "",
        "PLUGIN_OUT": str(tmp_path / "dsh-plugin-calls"),
    }
    if async_run:
        proc = subprocess.Popen(
            ["bash", "-c", f"source {stubs}; exec ./run.sh 42 {origin} {ai_base}" + (f" {route}" if route else "")],
            cwd=job,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        return job, ink, home, args_out, env_out, proc

    try:
        proc = subprocess.run(
            ["bash", "-c", f"source {stubs}; exec ./run.sh 42 {origin} {ai_base}" + (f" {route}" if route else "")],
            cwd=job,
            env=env,
            capture_output=True,
            text=True,
            timeout=60,
        )
    finally:
        if lock_proc is not None:
            lock_proc.kill()
            lock_proc.wait()
    return job, ink, home, args_out, env_out, proc


def test_run_sh_end_to_end(tmp_path):
    job, ink, home, args_out, env_out, proc = _e2e(tmp_path, ss_listens=True)

    assert proc.returncode == 0, proc.stderr
    assert "dsh harness listening on" in proc.stdout

    info = json.loads((job / "app_login.info").read_text())
    assert info["PORT"].isdigit() and int(info["PORT"]) > 0
    assert info["TOKEN"] == "TOK-abc_1" and info["JOB_ID"] == "42"
    assert info["HOST"]
    # connect() rebuilds the URL from this: the entry the job advertises
    assert info["PUBLIC_URL"].startswith("https://ink.example/dsh/")

    args = args_out.read_text()
    assert "web --host" in args and "--port " in args and "--port 0" not in args
    assert "--trusted-host ink.example" in args
    assert "--public-url https://ink.example/dsh/" in args
    import getpass

    assert f"/{getpass.getuser()}/" in args

    assert (home / ".dsh").is_symlink()
    assert (home / ".dsh").resolve() == (ink / "dsh").resolve()

    # The token must not leak into the job log on any stream, and every file
    # this job writes is private.
    assert "TOK-abc_1" not in proc.stdout
    assert "TOK-abc_1" not in proc.stderr
    assert "token=REDACTED" in proc.stdout
    assert stat.S_IMODE((job / "app_login.info").stat().st_mode) == 0o600
    assert stat.S_IMODE((job / "dsh.log").stat().st_mode) == 0o600

    # Tool caches must stay off the (AFS) home: XDG under .ink/xdg, the npm/pnpm
    # ones next to the dsh home (which is scratchfs for a managed home).
    env_dump = json.loads(env_out.read_text())
    for name in ("XDG_DATA_HOME", "XDG_CACHE_HOME"):
        assert env_dump[name].startswith(str(ink / "xdg")), name
    for name in ("npm_config_cache", "npm_config_store_dir"):
        assert env_dump[name].startswith(str(home / ".dsh")), name
    # dsh 0.3.0 dropped connection.requestRejection; the whale-balance plugin
    # falls back to its own loopback fence and needs the proxied authority.
    assert env_dump["DSHW_TRUSTED_HOSTS"] == "ink.example"


def test_run_sh_root_route_uses_the_proxy_entry(tmp_path):
    job, _, _, args_out, env_out, proc = _e2e(
        tmp_path, ss_listens=True, origin="https://ink.example:8448", route="root"
    )

    assert proc.returncode == 0, proc.stderr
    args = args_out.read_text()
    # dsh owns the gateway origin: no path segments in --public-url, and the
    # trusted authority carries the proxy port (dsh's Host fence compares the
    # full authority).
    assert "--public-url https://ink.example:8448/ --trusted-host ink.example:8448" in args
    info = json.loads((job / "app_login.info").read_text())
    assert info["PUBLIC_URL"] == "https://ink.example:8448/"
    env_dump = json.loads(env_out.read_text())
    assert env_dump["DSHW_TRUSTED_HOSTS"] == "ink.example:8448"


def test_run_sh_bumps_a_profile_pinned_to_an_older_runtime(tmp_path):
    """0.2.2-rc.5 disabled the rc.1 session plugins and the session list went
    blank; the launcher must move those pins forward instead."""
    job, _, _, _, _, proc = _e2e(
        tmp_path, ss_listens=True, dsh_version="0.2.2-rc.5",
        stale_plugin=("@deepseek-ai/dsh-experimental-session-search", "0.2.2-rc.1"),
    )
    assert proc.returncode == 0, proc.stderr
    calls = (tmp_path / "dsh-plugin-calls").read_text()
    assert "plugin --profile web add @deepseek-ai/dsh-experimental-session-search@0.2.2-rc.5" in calls
    assert "predates dsh 0.2.2-rc.5" in proc.stdout + proc.stderr


def test_run_sh_warns_and_starts_when_the_bump_fails(tmp_path):
    """A failed bump must not block the job, and must not repeat forever."""
    job, _, home, _, _, proc = _e2e(
        tmp_path, ss_listens=True, dsh_version="0.2.2-rc.5", plugin_fail=True,
        stale_plugin=("@deepseek-ai/dsh-experimental-session-search", "0.2.2-rc.1"),
    )
    assert proc.returncode == 0, proc.stderr
    assert "dsh harness listening on" in proc.stdout
    assert "could not update" in proc.stderr
    # one attempt per runtime version: the marker stops the next start
    marker = home / ".dsh" / "profiles" / "web" / ".ink-bumped"
    assert marker.read_text().split()[0] == "0.2.2-rc.5"
    # the plugin's own output stays readable after the server log is truncated
    assert (home / ".dsh" / "profiles" / "web" / ".ink-plugin.log").exists()


def test_run_sh_does_not_retry_within_the_ttl(tmp_path):
    """A failed bump is retried after BUMP_RETRY_SECONDS, not on every start."""
    job, _, _, _, _, proc = _e2e(
        tmp_path, ss_listens=True, dsh_version="0.2.2-rc.5",
        stale_plugin=("@deepseek-ai/dsh-experimental-session-search", "0.2.2-rc.1"),
        bump_marker="0.2.2-rc.5 9999999999",
    )
    assert proc.returncode == 0, proc.stderr
    assert not (tmp_path / "dsh-plugin-calls").exists()


def test_run_sh_leaves_a_newer_pin_alone(tmp_path):
    """~/.dsh is shared with the login node: never downgrade its pins."""
    job, _, _, _, _, proc = _e2e(
        tmp_path, ss_listens=True, dsh_version="0.2.2-rc.5",
        stale_plugin=("@deepseek-ai/dsh-experimental-session-search", "0.2.3-rc.0"),
    )
    assert proc.returncode == 0, proc.stderr
    assert not (tmp_path / "dsh-plugin-calls").exists()
    assert "is newer than dsh" in proc.stderr


def test_run_sh_leaves_a_final_pin_alone(tmp_path):
    """0.2.2 outranks 0.2.2-rc.5: sort -V does not know that, the launcher must."""
    job, _, _, _, _, proc = _e2e(
        tmp_path, ss_listens=True, dsh_version="0.2.2-rc.5",
        stale_plugin=("@deepseek-ai/dsh-experimental-session-search", "0.2.2"),
    )
    assert proc.returncode == 0, proc.stderr
    assert not (tmp_path / "dsh-plugin-calls").exists()


def test_run_sh_bumps_an_rc_pin_under_a_final_runtime(tmp_path):
    """semver: 0.2.2-rc.5 < 0.2.2, so a final runtime must still bump the rc."""
    job, _, _, _, _, proc = _e2e(
        tmp_path, ss_listens=True, dsh_version="0.2.2",
        stale_plugin=("@deepseek-ai/dsh-experimental-session-search", "0.2.2-rc.5"),
    )
    assert proc.returncode == 0, proc.stderr
    calls = (tmp_path / "dsh-plugin-calls").read_text()
    assert "@deepseek-ai/dsh-experimental-session-search@0.2.2" in calls


def test_run_sh_retries_after_the_ttl(tmp_path):
    job, _, _, _, _, proc = _e2e(
        tmp_path, ss_listens=True, dsh_version="0.2.2-rc.5",
        stale_plugin=("@deepseek-ai/dsh-experimental-session-search", "0.2.2-rc.1"),
        bump_marker="0.2.2-rc.5 1",
    )
    assert proc.returncode == 0, proc.stderr
    assert (tmp_path / "dsh-plugin-calls").exists()


def test_run_sh_retries_when_the_runtime_changes(tmp_path):
    job, _, _, _, _, proc = _e2e(
        tmp_path, ss_listens=True, dsh_version="0.2.2-rc.5",
        stale_plugin=("@deepseek-ai/dsh-experimental-session-search", "0.2.2-rc.1"),
        bump_marker="0.2.2-rc.4 9999999999",
    )
    assert proc.returncode == 0, proc.stderr
    assert (tmp_path / "dsh-plugin-calls").exists()


def test_run_sh_updates_every_stale_package(tmp_path):
    job, _, _, _, _, proc = _e2e(
        tmp_path, ss_listens=True, dsh_version="0.2.2-rc.5",
        stale_plugin={
            "@deepseek-ai/dsh-experimental-session-search": "0.2.2-rc.1",
            "@deepseek-ai/dsh-tool-session-query": "0.2.2-rc.2",
        },
    )
    assert proc.returncode == 0, proc.stderr
    calls = (tmp_path / "dsh-plugin-calls").read_text()
    assert "dsh-experimental-session-search@0.2.2-rc.5" in calls
    assert "dsh-tool-session-query@0.2.2-rc.5" in calls


def test_run_sh_leaves_a_matching_profile_alone(tmp_path):
    job, _, _, _, _, proc = _e2e(
        tmp_path, ss_listens=True, dsh_version="0.2.2-rc.5",
        stale_plugin=("@deepseek-ai/dsh-experimental-session-search", "0.2.2-rc.5"),
    )
    assert proc.returncode == 0, proc.stderr
    assert not (tmp_path / "dsh-plugin-calls").exists()


def _assert_start_refused(tmp_path, **kwargs):
    job, _, _, _, _, proc = _e2e(tmp_path, **kwargs)
    assert proc.returncode == 1
    assert "not listening" in proc.stderr
    assert not (job / "app_login.info").exists()


def test_run_sh_refuses_when_home_is_locked(tmp_path):
    job, _, _, _, _, proc = _e2e(tmp_path, ss_listens=True, hold_lock=True)
    assert proc.returncode == 1
    assert "already holds" in proc.stderr
    assert not (job / "app_login.info").exists()


def test_run_sh_refuses_when_bound_address_differs(tmp_path):
    # ss shows the port, but on another interface: the proxy dials APP_RUN_HOST.
    _assert_start_refused(tmp_path, ss_listens=True, ss_addr="10.9.9.9")


def test_run_sh_retries_when_the_port_is_taken(tmp_path):
    job, _, _, args_out, _, proc = _e2e(tmp_path, ss_listens=True, retry_once=True)
    assert proc.returncode == 0, proc.stderr
    assert "retrying with a new port" in proc.stderr
    assert "dsh harness listening on" in proc.stdout

    # The port that actually made it into the login info must be the retried
    # one, and the public URL must advertise the same port.
    info = json.loads((job / "app_login.info").read_text())
    busy = (tmp_path / "busy-port").read_text()
    assert info["PORT"] != busy
    args = args_out.read_text()
    assert f"--port {info['PORT']}" in args
    import getpass

    assert f"/{info['PORT']}/{getpass.getuser()}/" in args
    # both attempts stay in the log, so a failure explains itself
    log = (job / "dsh.log").read_text()
    assert log.count("=== dsh attempt") == 2


def test_run_sh_exits_on_term_during_startup(tmp_path):
    # dsh never reports a banner, so the script sits in the wait loop; a
    # condor_rm there must terminate the script (143) rather than be swallowed.
    _, _, home, _, _, proc = _e2e(tmp_path, ss_listens=True, hang=True, async_run=True)
    time.sleep(1.5)
    proc.terminate()
    try:
        rc = proc.wait(timeout=10)
    finally:
        if proc.poll() is None:
            proc.kill()
    assert rc == 143, (rc, proc.stderr.read() if proc.stderr else "")


def test_run_sh_starts_without_an_ink_root(tmp_path):
    # No .ink root: no symlink, no /xdg and no dsh-home caches — warn and leave
    # the home alone (the AFS home must not be turned into a dsh home).
    job, ink, home, _, env_out, proc = _e2e(tmp_path, ss_listens=True, ink_root_empty=True)
    assert proc.returncode == 0, proc.stderr
    assert "cannot resolve the .ink root" in proc.stderr
    assert not (home / ".dsh").is_symlink()
    assert not (ink / "dsh").exists()
    assert (job / "app_login.info").exists()
    env_dump = json.loads(env_out.read_text())
    for name in ("XDG_DATA_HOME", "XDG_CACHE_HOME", "npm_config_cache", "npm_config_store_dir"):
        assert name not in env_dump, name
    assert not (home / ".dsh" / ".npm-cache").exists()
    assert not (home / ".dsh" / ".pnpm-store").exists()


def test_run_sh_skips_pnpm_setup_without_an_ink_root(tmp_path):
    # No root and no pnpm: must not install into the AFS ~/.dsh, and the
    # missing-pnpm warning still has to reach the log.
    _, _, home, _, _, proc = _e2e(tmp_path, ss_listens=True, ink_root_empty=True,
                                  pnpm_on_path=False)
    assert proc.returncode == 0, proc.stderr
    assert "no pnpm on PATH" in proc.stdout
    assert not (home / ".dsh" / ".pnpm").exists()
    assert not (home / "npm-args").exists()


def test_run_sh_uses_a_linked_home_without_an_ink_root(tmp_path):
    # No root, but ~/.dsh is a symlink an earlier deployment left behind: keep
    # the caches there instead of falling back to npm's defaults.
    _, _, home, _, env_out, proc = _e2e(tmp_path, ss_listens=True, ink_root_empty=True,
                                       dsh_home="link")
    assert proc.returncode == 0, proc.stderr
    env_dump = json.loads(env_out.read_text())
    assert env_dump["npm_config_cache"] == str(home / ".dsh" / ".npm-cache")
    assert env_dump["npm_config_store_dir"] == str(home / ".dsh" / ".pnpm-store")


def test_run_sh_ignores_a_plain_home_without_an_ink_root(tmp_path):
    # A plain ~/.dsh may be what dsh's own --dump-config made in the AFS home;
    # from the second run on it must not attract the caches.
    _, _, home, _, env_out, proc = _e2e(tmp_path, ss_listens=True, ink_root_empty=True,
                                       dsh_home="dir")
    assert proc.returncode == 0, proc.stderr
    env_dump = json.loads(env_out.read_text())
    for name in ("npm_config_cache", "npm_config_store_dir"):
        assert name not in env_dump, name
    assert not (home / ".dsh" / ".npm-cache").exists()


def test_run_sh_starts_when_the_ss_probe_fails(tmp_path):
    # A broken probe must not fail an otherwise healthy job (same policy as
    # dsh_active): start, warn, and still advertise the URL.
    job, _, _, _, _, proc = _e2e(tmp_path, ss_listens=False, ss_broken=True)
    assert proc.returncode == 0, proc.stderr
    assert "skipping the listener check" in proc.stderr
    assert (job / "app_login.info").exists()


def test_run_sh_keeps_a_matching_managed_pnpm(tmp_path):
    # Bumping PNPM_VERSION must not reinstall for homes already on that major.
    _, _, home, _, _, proc = _e2e(tmp_path, ss_listens=True, managed_pnpm_version="10.18.2")
    assert proc.returncode == 0, proc.stderr
    assert not (home / "npm-args").exists()


def test_run_sh_reinstalls_a_stale_managed_pnpm(tmp_path):
    # Older homes follow a PNPM_VERSION bump instead of silently staying behind.
    _, _, home, _, _, proc = _e2e(tmp_path, ss_listens=True, managed_pnpm_version="9.15.0")
    assert proc.returncode == 0, proc.stderr
    args = (home / "npm-args").read_text().splitlines()
    assert "pnpm@10" in args
    # the binary must land in the dsh home, not in .ink/xdg
    assert args[args.index("--prefix") + 1] == str(home / ".dsh" / ".pnpm")


def test_run_sh_refuses_when_address_is_a_superstring(tmp_path):
    # "110.1.2.3" contains "10.1.2.3": substring matching would let it through.
    _assert_start_refused(tmp_path, ss_listens=True, ss_addr_prefix="1")


def test_run_sh_refuses_when_nothing_listens(tmp_path):
    _assert_start_refused(tmp_path, ss_listens=False)


def test_dsh_active_fails_open_when_ss_errors(tmp_path):
    assert _run_dsh_active(tmp_path, "exit 1") == "ACTIVE"


def test_dsh_active_fails_open_without_ss(tmp_path):
    assert _run_dsh_active(tmp_path, None) == "ACTIVE"


# The ~/.dsh block is inline in run.sh (the job runs one self-contained script).
# Extract it by explicit markers and run the real code against a throwaway HOME.
_DATADIR_BLOCK = re.compile(r"(DSH_HOME_LINK=.*?)\n\n# ---- keep tool caches", re.S)


def _run_datadir_block(tmp_path):
    home = tmp_path / "home"
    home.mkdir(exist_ok=True)
    target = tmp_path / "scratch" / ".ink" / "dsh"
    block = _DATADIR_BLOCK.search(RUN_SH.read_text()).group(1)
    block = block.replace('DSH_HOME_LINK="${HOME}/.dsh"', f'DSH_HOME_LINK="{home}/.dsh"')
    block = re.sub(r"^DSH_TARGET=.*$", f'DSH_TARGET="{target}"', block, count=1, flags=re.M)
    subprocess.run(
        ["bash", "-c", "set -u\n" + block],
        check=True,
        capture_output=True,
        text=True,
        env={"HOME": str(home), "PATH": "/usr/bin:/bin"},
    )
    return home, target


def test_datadir_respects_existing_directory(tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    (home / ".dsh").mkdir()
    (home / ".dsh" / "marker").write_text("mine")
    home, target = _run_datadir_block(tmp_path)
    assert not (home / ".dsh").is_symlink()
    assert (home / ".dsh" / "marker").read_text() == "mine"
    assert not target.exists()


def test_datadir_repoints_broken_symlink(tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    (home / ".dsh").symlink_to(tmp_path / "gone")
    home, target = _run_datadir_block(tmp_path)
    assert (home / ".dsh").is_symlink()
    assert (home / ".dsh").resolve() == target.resolve()


def _dsh_active_fn():
    return re.search(r"^dsh_active\(\) \{.*?^\}", RUN_SH.read_text(), re.S | re.M).group(0)


def _run_dsh_active(tmp_path, ss_body: str | None) -> str:
    if ss_body is None:
        cmd = str(tmp_path / "no-such-ss")  # probe binary missing
    else:
        fake = tmp_path / "ss"
        fake.write_text("#!/bin/bash\n" + ss_body + "\n")
        fake.chmod(0o755)
        cmd = str(fake)
    script = f"APP_PORT=12345\nSS_CMD={cmd}\n{_dsh_active_fn()}\n"
    script += "dsh_active && echo ACTIVE || echo INACTIVE\n"
    out = subprocess.run(["bash", "-c", script], capture_output=True, text=True)
    return out.stdout.strip().splitlines()[-1]


def test_dsh_active_reads_estab_on_our_port(tmp_path):
    assert _run_dsh_active(
        tmp_path, 'echo "ESTAB 0 0 10.1.2.3:12345 10.1.2.99:5555"'
    ) == "ACTIVE"
    # same port but not ESTAB (a listener, not a browser connection)
    assert _run_dsh_active(
        tmp_path, 'echo "LISTEN 0 511 10.1.2.3:12345 0.0.0.0:*"'
    ) == "INACTIVE"
    # ESTAB on someone else's port
    assert _run_dsh_active(
        tmp_path, 'echo "ESTAB 0 0 10.1.2.3:9999 10.1.2.99:5555"'
    ) == "INACTIVE"


def test_aklog_prefix_uses_the_user_ccache(monkeypatch):
    monkeypatch.setattr(
        "fastink.common.utils.get_krb5cc",
        lambda **kwargs: (None, None, "/tmp/krb5cc_alice"),
    )
    prefix = app_module._aklog_prefix("alice")
    assert "KRB5CCNAME=/tmp/krb5cc_alice" in prefix
    assert "aklog" in prefix


def test_aklog_prefix_is_empty_without_a_ccache(monkeypatch):
    def missing(**kwargs):
        raise RuntimeError("no ccache")

    monkeypatch.setattr("fastink.common.utils.get_krb5cc", missing)
    assert app_module._aklog_prefix("alice") == ""


def test_prepare_submit_writes_the_platform_key(monkeypatch, tmp_path):
    """The site key must reach the job's .env without a real platform call."""
    seen = {}

    async def fake_key(username):
        seen["username"] = username
        return "sk-platform"

    def fake_write(username, target, key):
        seen["write"] = (username, target, key)

    monkeypatch.setattr(
        app_module, "get_config",
        lambda section, key, fallback=None, **kwargs: (
            "https://aiapi.example/apiv2" if key == "dsh_ai_base_url" else fallback
        ),
    )
    monkeypatch.setattr("fastink.auth.platform_api.get_user_api_key", fake_key)
    monkeypatch.setattr(app_module, "_write_env_key_as_user", fake_write)

    job_dir = str(tmp_path / ".ink" / "Jobs" / "htc" / "dsh-1")
    args = asyncio.run(
        APP.prepare_submit(username="alice", uid=1000, job_dir=job_dir)
    )
    assert args == "$(ClusterId) https://ink.example https://aiapi.example/apiv2 path"
    assert seen["username"] == "alice"
    assert seen["write"][0] == "alice"
    assert seen["write"][2] == "sk-platform"
    assert seen["write"][1] == job_dir


def test_prepare_submit_skips_site_ai_without_a_base_url(monkeypatch):
    """Empty computing.dsh_ai_base_url means no embedding and no key write."""
    monkeypatch.setattr(app_module, "get_config", lambda *args, **kwargs: "")
    called = []

    async def fake_key(username):
        called.append(username)
        return "sk-platform"

    monkeypatch.setattr("fastink.auth.platform_api.get_user_api_key", fake_key)
    args = asyncio.run(APP.prepare_submit(username="alice", uid=1000, job_dir="/job"))
    assert args == "$(ClusterId) https://ink.example - path"
    assert called == []


def test_write_env_key_returns_on_su_timeout(monkeypatch):
    """A hung su/PAM must not block the submit path."""
    def boom(*args, **kwargs):
        raise subprocess.TimeoutExpired(cmd="su", timeout=10)

    monkeypatch.setattr("subprocess.run", boom)
    app_module._write_env_key_as_user("root", "/tmp/dsh", "sk-timeout")


def test_write_env_key_as_user_writes_the_handoff(tmp_path):
    target = tmp_path / "job"
    target.mkdir()
    app_module._write_env_key_as_user("root", str(target), "sk-unit")
    path = target / ".dsh-env"
    assert path.read_text() == "HEPAI_API_KEY=sk-unit\n"
    assert oct(path.stat().st_mode)[-3:] == "600"


def test_run_sh_merges_the_handoff_key_into_an_existing_env(tmp_path):
    job, ink, home, _, _, proc = _e2e(
        tmp_path, ss_listens=True, dsh_home="dir",
        home_env="OTHER=1\nHEPAI_API_KEY=old\n",
        ai_handoff="HEPAI_API_KEY=sk-new\n",
    )
    assert proc.returncode == 0, proc.stderr
    text = (home / ".dsh" / ".env").read_text()
    assert "OTHER=1" in text
    assert "HEPAI_API_KEY=sk-new" in text
    assert "HEPAI_API_KEY=old" not in text
    assert oct((home / ".dsh" / ".env").stat().st_mode)[-3:] == "600"


def test_run_sh_merges_the_handoff_key(tmp_path):
    job, ink, home, _, _, proc = _e2e(
        tmp_path, ss_listens=True, ai_handoff="HEPAI_API_KEY=sk-handoff\n",
    )
    assert proc.returncode == 0, proc.stderr
    assert "HEPAI_API_KEY=sk-handoff" in (home / ".dsh" / ".env").read_text()
    assert not (job / ".dsh-env").exists()


def test_prepare_ai_key_times_out(monkeypatch, tmp_path):
    async def never(**kwargs):
        await asyncio.sleep(30)

    timeouts = []

    async def fake_wait(coro, timeout):
        timeouts.append(timeout)
        coro.close()
        raise asyncio.TimeoutError

    called = []
    monkeypatch.setattr("fastink.auth.platform_api.get_user_api_key", never)
    monkeypatch.setattr(app_module.asyncio, "wait_for", fake_wait)
    monkeypatch.setattr(
        app_module, "_write_env_key_as_user", lambda *args: called.append(args)
    )
    asyncio.run(APP._prepare_ai_key(username="alice", job_dir=str(tmp_path)))
    assert called == []
    assert timeouts == [10]


def test_run_sh_drops_the_empty_document_marker(tmp_path):
    """dsh ships the patch as comments plus a bare `[]`; entries after it are
    invalid YAML and dsh refuses to start."""
    ink = tmp_path / "ink" / ".ink"
    ink.mkdir(parents=True)
    header = (
        "# Your patch layer for this dsh profile, applied after every bundle layer:\n"
        "# a top-level YAML array of loader patch entries.\n"
        "[]\n"
    )
    target = _seed_env_home(
        tmp_path, ink, patch_text=header, models=["deepseek-ai/deepseek-v4.1-flash"]
    )
    _e2e(tmp_path, ss_listens=True)

    patch = (target / "profiles" / "web" / "cordis.patch.yml").read_text()
    assert "[]" not in patch.splitlines()
    assert "- id: llm-pi-ai" in patch
    assert patch.count("agent-default-model") == 1


def test_run_sh_repairs_a_marker_left_by_an_older_seed(tmp_path):
    ink = tmp_path / "ink" / ".ink"
    ink.mkdir(parents=True)
    broken = (
        "# header\n"
        "[]\n"
        "- id: llm-pi-ai\n"
        "  config:\n"
        "    providers:\n"
        "      mine:\n"
        "        api: openai-completions\n"
    )
    target = _seed_env_home(
        tmp_path, ink, patch_text=broken, models=["deepseek-ai/deepseek-v4.1-flash"]
    )
    _e2e(tmp_path, ss_listens=True)

    patch = (target / "profiles" / "web" / "cordis.patch.yml").read_text()
    assert "[]" not in patch.splitlines()
    assert "mine:" in patch                      # the user's route survives
    assert patch.count("id: llm-pi-ai") == 1


def _seed_env_home(tmp_path, ink, *, patch_text=None, key="sk-test", models=None):
    target = ink / "dsh"
    (target / "profiles" / "web").mkdir(parents=True, exist_ok=True)
    (target / ".env").write_text(f"HEPAI_API_KEY={key}\n")
    (target / ".env").chmod(0o600)
    if patch_text is not None:
        (target / "profiles" / "web" / "cordis.patch.yml").write_text(patch_text)
    if models is not None:
        # Fresh catalog cache: keeps the tests off the network.
        (target / ".ink-models-v2.json").write_text(
            json.dumps({"data": [{"id": m} for m in models]})
        )
    home = tmp_path / "home"
    home.mkdir(exist_ok=True)
    (home / ".dsh").symlink_to(target)
    return target


def test_run_sh_seeds_hepai_provider(tmp_path):
    ink = tmp_path / "ink" / ".ink"
    ink.mkdir(parents=True)
    target = _seed_env_home(
        tmp_path, ink, models=["deepseek-ai/deepseek-v4.1-flash", "openai/gpt-5.5"]
    )
    _, _, _, _, _, proc = _e2e(tmp_path, ss_listens=True)

    patch = (target / "profiles" / "web" / "cordis.patch.yml").read_text()
    assert "https://aiapi.ihep.ac.cn/apiv2" in patch
    # the whole catalog is offered, with the site model as the default
    assert "id: 'deepseek-ai/deepseek-v4.1-flash'" in patch
    assert "id: 'openai/gpt-5.5'" in patch
    assert "name: 'DeepSeek V4.1 Flash (HEP AI)'" in patch
    assert "model: 'deepseek-ai/deepseek-v4.1-flash'" in patch
    assert patch.count("id: llm-pi-ai") == 1
    # the key is exported and probed, so the job log answers auth questions
    assert "[INK] HEP AI preflight:" in proc.stdout
    args = (tmp_path / "home" / "curl-args").read_text()
    assert "-K" in args                     # header comes from a 0600 config
    assert "sk-test" not in args            # ... so the key is never an argument
    assert patch.count("agent-default-model") == 1


def test_run_sh_keeps_user_provider_and_adds_hepai(tmp_path):
    ink = tmp_path / "ink" / ".ink"
    ink.mkdir(parents=True)
    own = (
        "- id: llm-pi-ai\n"
        "  config:\n"
        "    providers:\n"
        "      mine:\n"
        "        api: openai-completions\n"
        "        baseURL: https://example.com/v1\n"
        "        models:\n"
        "          - id: foo-1\n"
        "- id: agent-default-model\n"
        "  config:\n"
        "    provider: mine\n"
        "    model: foo-1\n"
    )
    target = _seed_env_home(
        tmp_path, ink, patch_text=own, models=["deepseek-ai/deepseek-v4.1-flash"]
    )
    _e2e(tmp_path, ss_listens=True)

    patch = (target / "profiles" / "web" / "cordis.patch.yml").read_text()
    # the user's provider survives, ours is added next to it
    assert "mine:" in patch and "https://example.com/v1" in patch
    assert "id: foo-1" in patch
    assert "      hepai:" in patch
    assert "id: 'deepseek-ai/deepseek-v4.1-flash'" in patch
    # their own default model is left alone
    assert "model: foo-1" in patch


def test_run_sh_only_adds_models_the_platform_dropped_stay(tmp_path):
    """The curated list is add-only: a model we seeded before but the platform
    no longer recommends must survive, because the user's own additions live in
    the same list and cannot be told apart from ours."""
    ink = tmp_path / "ink" / ".ink"
    ink.mkdir(parents=True)
    own = (
        "- id: llm-pi-ai\n"
        "  config:\n"
        "    providers:\n"
        "      hepai:\n"
        "        models:\n"
        "          - id: 'dropped-by-platform'\n"
        "            name: 'old entry'\n"
        "- id: agent-default-model\n"
        "  config:\n"
        "    provider: hepai\n"
        "    model: 'deepseek-ai/deepseek-v4.1-flash'\n"
    )
    target = _seed_env_home(
        tmp_path, ink, patch_text=own, models=["deepseek-ai/deepseek-v4.1-flash"]
    )
    _e2e(tmp_path, ss_listens=True)

    patch = (target / "profiles" / "web" / "cordis.patch.yml").read_text()
    assert "dropped-by-platform" in patch
    assert "id: 'deepseek-ai/deepseek-v4.1-flash'" in patch
    assert patch.count("agent-default-model") == 1


def test_run_sh_resets_the_old_full_catalogue(tmp_path):
    """The 2026-11 seed wrote ~171 models; anything above the threshold is a
    machine-written list, so it is replaced by the curated one."""
    ink = tmp_path / "ink" / ".ink"
    ink.mkdir(parents=True)
    entries = "".join(
        f"          - id: 'vendor{i}/model-{i}'\n" for i in range(171)
    )
    old = (
        "- id: llm-pi-ai\n"
        "  config:\n"
        "    providers:\n"
        "      hepai:\n"
        "        models:\n"
        + entries
        + "- id: agent-default-model\n"
        "  config:\n"
        "    provider: hepai\n"
        "    model: 'deepseek-ai/deepseek-v4.1-flash'\n"
    )
    target = _seed_env_home(
        tmp_path,
        ink,
        patch_text=old,
        models=["deepseek-ai/deepseek-v4.1-flash", "zhipu/glm-5.2"],
    )
    _e2e(tmp_path, ss_listens=True)

    patch = (target / "profiles" / "web" / "cordis.patch.yml").read_text()
    assert "vendor0/model-0" not in patch
    assert patch.count("          - id:") == 2
    assert "id: 'zhipu/glm-5.2'" in patch
    assert patch.count("agent-default-model") == 1


def test_run_sh_reset_only_counts_our_own_route(tmp_path):
    """Other providers may hold far more models than the threshold; only the
    `hepai` route we maintain is counted, so they must never be reset."""
    ink = tmp_path / "ink" / ".ink"
    ink.mkdir(parents=True)
    mine = "".join(
        f"          - id: 'other/model-{i}'\n" for i in range(200)
    )
    own = (
        "- id: llm-pi-ai\n"
        "  config:\n"
        "    providers:\n"
        "      mine:\n"
        "        api: openai-completions\n"
        "        models:\n"
        + mine
        + "      hepai:\n"
        "        models:\n"
        "          - id: 'user-hepai-pick'\n"
        "- id: agent-default-model\n"
        "  config:\n"
        "    provider: mine\n"
        "    model: 'other/model-0'\n"
    )
    target = _seed_env_home(
        tmp_path, ink, patch_text=own, models=["deepseek-ai/deepseek-v4.1-flash"]
    )
    _e2e(tmp_path, ss_listens=True)

    patch = (target / "profiles" / "web" / "cordis.patch.yml").read_text()
    assert patch.count("- id: 'other/model-") == 200   # untouched
    assert "user-hepai-pick" in patch                  # add-only, not reset
    assert "id: 'deepseek-ai/deepseek-v4.1-flash'" in patch
    assert "model: 'other/model-0'" in patch            # user default kept


def test_run_sh_repairs_a_default_the_route_no_longer_offers(tmp_path):
    """A pick from the old full catalogue can only fail; the launcher moves it
    to the recommendation instead of leaving a dead model selected."""
    ink = tmp_path / "ink" / ".ink"
    ink.mkdir(parents=True)
    old = (
        "- id: llm-pi-ai\n"
        "  config:\n"
        "    providers:\n"
        "      hepai:\n"
        "        models:\n"
        "          - id: 'deepseek-ai/deepseek-v4.1-flash'\n"
        "- id: agent-default-model\n"
        "  config:\n"
        "    provider: hepai\n"
        "    model: 'zhipu/glm-5'\n"
    )
    target = _seed_env_home(
        tmp_path,
        ink,
        patch_text=old,
        models=["deepseek-ai/deepseek-v4.1-flash", "zhipu/glm-5.2"],
    )
    _e2e(tmp_path, ss_listens=True)

    patch = (target / "profiles" / "web" / "cordis.patch.yml").read_text()
    assert "model: 'deepseek-ai/deepseek-v4.1-flash'" in patch


def test_run_sh_keeps_a_default_the_route_still_offers(tmp_path):
    ink = tmp_path / "ink" / ".ink"
    ink.mkdir(parents=True)
    own = (
        "- id: llm-pi-ai\n"
        "  config:\n"
        "    providers:\n"
        "      hepai:\n"
        "        models:\n"
        "          - id: 'zhipu/glm-5.2'\n"
        "- id: agent-default-model\n"
        "  config:\n"
        "    provider: hepai\n"
        "    model: 'zhipu/glm-5.2'\n"
    )
    target = _seed_env_home(
        tmp_path, ink, patch_text=own, models=["deepseek-ai/deepseek-v4.1-flash"]
    )
    _e2e(tmp_path, ss_listens=True)

    patch = (target / "profiles" / "web" / "cordis.patch.yml").read_text()
    assert "model: 'zhipu/glm-5.2'" in patch


def test_run_sh_seeds_the_list_when_hepai_route_is_missing(tmp_path):
    ink = tmp_path / "ink" / ".ink"
    ink.mkdir(parents=True)
    own = (
        "- id: llm-pi-ai\n"
        "  config:\n"
        "    providers:\n"
        "      mine:\n"
        "        api: openai-completions\n"
        "- id: agent-default-model\n"
        "  config:\n"
        "    provider: hepai\n"
        "    model: 'zhipu/glm-5'\n"
    )
    target = _seed_env_home(
        tmp_path,
        ink,
        patch_text=own,
        models=["deepseek-ai/deepseek-v4.1-flash", "zhipu/glm-5.2"],
    )
    _e2e(tmp_path, ss_listens=True)

    patch = (target / "profiles" / "web" / "cordis.patch.yml").read_text()
    assert "      mine:" in patch                    # other provider untouched
    assert patch.count("          - id:") == 2       # curated list, not just one
    # the stale default is repaired because the new route cannot serve it
    assert "model: 'deepseek-ai/deepseek-v4.1-flash'" in patch


def test_run_sh_keeps_an_explicit_alias_default(tmp_path):
    """The rolling alias is a user choice once it is in the list: the launcher
    must not drag it back to the pinned id on every start."""
    ink = tmp_path / "ink" / ".ink"
    ink.mkdir(parents=True)
    own = (
        "- id: llm-pi-ai\n"
        "  config:\n"
        "    providers:\n"
        "      hepai:\n"
        "        models:\n"
        "          - id: 'deepseek-ai/deepseek-flash'\n"
        "- id: agent-default-model\n"
        "  config:\n"
        "    provider: hepai\n"
        "    model: 'deepseek-ai/deepseek-flash'\n"
    )
    target = _seed_env_home(
        tmp_path,
        ink,
        patch_text=own,
        models=["deepseek-ai/deepseek-v4.1-flash", "deepseek-ai/deepseek-flash"],
    )
    _e2e(tmp_path, ss_listens=True)

    patch = (target / "profiles" / "web" / "cordis.patch.yml").read_text()
    assert "model: 'deepseek-ai/deepseek-flash'" in patch


def test_run_sh_seeds_a_route_that_has_no_providers_block(tmp_path):
    ink = tmp_path / "ink" / ".ink"
    ink.mkdir(parents=True)
    own = (
        "- id: llm-pi-ai\n"
        "  config:\n"
        "    timeout: 30\n"
    )
    target = _seed_env_home(
        tmp_path,
        ink,
        patch_text=own,
        models=["deepseek-ai/deepseek-v4.1-flash", "zhipu/glm-5.2"],
    )
    _e2e(tmp_path, ss_listens=True)

    patch = (target / "profiles" / "web" / "cordis.patch.yml").read_text()
    assert "timeout: 30" in patch                    # user's own key kept
    assert patch.count("          - id:") == 2       # curated list seeded
    assert "model: 'deepseek-ai/deepseek-v4.1-flash'" in patch


def test_run_sh_upgrades_previous_seed(tmp_path):
    ink = tmp_path / "ink" / ".ink"
    ink.mkdir(parents=True)
    old = (
        "- id: llm-pi-ai\n"
        "  config:\n"
        "    providers:\n"
        "      hepai:\n"
        "        api: openai-completions\n"
        "        models:\n"
        "          - id: deepseek-v4.1-flash\n"
        "- id: agent-default-model\n"
        "  config:\n"
        "    provider: hepai\n"
        "    model: deepseek-v4.1-flash\n"
    )
    target = _seed_env_home(
        tmp_path,
        ink,
        patch_text=old,
        models=["deepseek-ai/deepseek-v4.1-flash", "deepseek-ai/deepseek-flash"],
    )
    _e2e(tmp_path, ss_listens=True)

    patch = (target / "profiles" / "web" / "cordis.patch.yml").read_text()
    # the seeded list is replaced by the catalog and the default follows it
    assert patch.count("id: 'deepseek-ai/deepseek-v4.1-flash'") == 1
    assert "model: 'deepseek-ai/deepseek-v4.1-flash'" in patch
    assert patch.count("agent-default-model") == 1
