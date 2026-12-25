"""Shared test fixtures for the deploy subsystem.

Adds deploy/ to sys.path while protecting the stdlib cmd/ module
from being shadowed.
"""
import importlib
import importlib.util
import sys
import sysconfig
from pathlib import Path

# Load the stdlib cmd.py by path. A plain ``import cmd`` can resolve to
# deploy/cmd/ when the tests are run with deploy/ as cwd, which defeats the
# protection below.
_CMD_STDLIB = Path(sysconfig.get_paths()["stdlib"]) / "cmd.py"
_SPEC = importlib.util.spec_from_file_location("cmd", _CMD_STDLIB)
assert _SPEC is not None and _SPEC.loader is not None
_stdlib_cmd = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(_stdlib_cmd)

_DEPLOY_ROOT = Path(__file__).resolve().parent.parent
if str(_DEPLOY_ROOT) not in sys.path:
    sys.path.insert(0, str(_DEPLOY_ROOT))

# stdlib cmd must stay in sys.modules, otherwise pdb will pick up
# deploy/cmd/ (which has no cmd.Cmd) and crash
sys.modules["cmd"] = _stdlib_cmd

import pytest  # noqa: E402


@pytest.fixture
def cmd_deploy():
    """Import ``deploy/cmd/deploy.py`` despite the stdlib ``cmd`` pin above."""
    stdlib_cmd = sys.modules.get("cmd")
    sys.modules.pop("cmd", None)
    try:
        yield importlib.import_module("cmd.deploy")
    finally:
        if stdlib_cmd is not None:
            sys.modules["cmd"] = stdlib_cmd


@pytest.fixture
def sample_answers() -> dict[str, object]:
    return {
        "profile": "quickstart",
        "image_source": "pull",
        "server_image": "ink/server:latest",
        "cron_image": "ink/cron:latest",
        "rootbrowse_image": "ink/rootbrowse:latest",
        "host_name": "localhost",
        "host_port": 8000,
        "public_base_url": "http://localhost:8000",
        "enable_nginx": False,
        "data_root": "/data/ink",
        "enable_xrootd": False,
        "enable_krb5": False,
        "enable_local_htcondor": False,
        "enable_host_slurm_client": False,
        "project_name": "fastink-test",
        "ink_production": False,
        "init_database": True,
        "db_name": "fastink",
        "db_user": "fastink",
        "db_root_password": "root123",
        "db_password": "pass123",
        "redis_password": "redis123",
        "workers": 4,
    }


@pytest.fixture
def compose_file(tmp_path: Path) -> Path:
    return tmp_path / "docker-compose.yml"
