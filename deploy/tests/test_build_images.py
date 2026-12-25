"""Build-mode docker build argument tests."""

import importlib
import sys
from pathlib import Path

_DEPLOY_ROOT = Path(__file__).resolve().parent.parent
if str(_DEPLOY_ROOT) not in sys.path:
    sys.path.insert(0, str(_DEPLOY_ROOT))

# The conftest keeps the stdlib cmd in sys.modules for pdb. Import the local
# cmd package explicitly so cmd.deploy and its cmd.common dependency resolve,
# then restore the stdlib module.
_stdlib_cmd = sys.modules.get("cmd")
sys.modules.pop("cmd", None)
try:
    deploy_mod = importlib.import_module("cmd.deploy")
finally:
    if _stdlib_cmd is not None:
        sys.modules["cmd"] = _stdlib_cmd


class _Progress:
    def advance(self, _tid):
        pass

    def stop(self):
        pass


def _answers(**overrides):
    answers = {
        "image_source": "build",
        "build_flavor": "public",
        "init_image": "fastink-init:local",
        "server_image": "fastink-server:local",
        "cron_image": "fastink-redis-cron:local",
        "rootbrowse_image": "fastink-rootbrowse:local",
        "xrootd_image": "fastink-xrootd:local",
        "htcondor_image": "fastink-htcondor:local",
        "db_image": "db:1",
        "redis_image": "redis:1",
        "nginx_image": "nginx:1",
        "enable_xrootd": True,
        "enable_local_htcondor": True,
        "enable_nginx": False,
    }
    answers.update(overrides)
    return answers


def test_build_mode_passes_base_and_flavor(monkeypatch):
    base_images = {
        "init": "almalinux:9.8",
        "server": "almalinux:9.8",
        "rootbrowse": "almalinux:9.8",
        "xrootd": "almalinux:9.8",
        "htcondor": "htcondor/base:23.0.28-el9",
    }
    commands = []
    monkeypatch.setattr(deploy_mod, "resolve_base_images", lambda _answers: base_images)
    monkeypatch.setattr(deploy_mod, "run_command", commands.append)
    monkeypatch.setattr(deploy_mod.cli_ui, "progress_bar", lambda *_a, **_k: (_Progress(), None))

    deploy_mod.build_or_pull_images(_answers())

    def build_args(name):
        return next(
            cmd for cmd in commands
            if cmd[:2] == ["docker", "build"]
            and f"deploy/images/{name}/Dockerfile" in cmd
        )

    assert "BASE_IMAGE=almalinux:9.8" in build_args("init")
    assert "BASE_IMAGE=almalinux:9.8" in build_args("server")
    assert "BUILD_FLAVOR=public" in build_args("server")
    assert "BASE_IMAGE=fastink-server:local" in build_args("cron")
    assert "BASE_IMAGE=almalinux:9.8" in build_args("rootbrowse")
    assert "BUILD_FLAVOR=public" in build_args("rootbrowse")
    assert "BASE_IMAGE=almalinux:9.8" in build_args("xrootd")
    assert "BASE_IMAGE=htcondor/base:23.0.28-el9" in build_args("htcondor")
    assert "BUILD_FLAVOR=public" not in build_args("init")


def test_ihep_base_with_public_flavor_warns(monkeypatch):
    base_images = {
        "init": "dockerhub.ihep.ac.cn/ink/base-almalinux:9",
        "server": "dockerhub.ihep.ac.cn/ink/base-almalinux:9",
        "rootbrowse": "dockerhub.ihep.ac.cn/ink/base-almalinux:9",
        "xrootd": "dockerhub.ihep.ac.cn/ink/base-almalinux:9",
        "htcondor": "dockerhub.ihep.ac.cn/ink/base-htcondor:23.0.28-el9",
    }
    warnings = []
    monkeypatch.setattr(deploy_mod, "resolve_base_images", lambda _answers: base_images)
    monkeypatch.setattr(deploy_mod, "run_command", lambda _cmd: None)
    monkeypatch.setattr(deploy_mod.cli_ui, "progress_bar", lambda *_a, **_k: (_Progress(), None))
    monkeypatch.setattr(deploy_mod.cli_ui, "warning", warnings.append)

    deploy_mod.build_or_pull_images(_answers())

    assert any("build_flavor=ihep" in warning for warning in warnings)
