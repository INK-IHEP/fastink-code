"""Tests for ``ink_ink_root`` in apps/shell.sh.

Job directories gained a ``<cluster_id>`` level (.ink/Jobs/<cluster>/<job>),
which silently broke every hardcoded ``${APP_PATH}/../../envs/...`` reference:
enode began generating its ssh host keys under ``.ink/Jobs/envs/sshd``, and
opencode/openchamber looked for the site env file one level too shallow and
quietly skipped it.  ``ink_ink_root`` walks up to the ``.ink`` directory instead,
so it is immune to further layout changes.
"""

import subprocess
from pathlib import Path

import pytest

SHELL_SH = (
    Path(__file__).resolve().parents[1] / "src" / "fastink" / "computing" / "apps" / "shell.sh"
)
HANDOFF_MARKER = "# -- hand off to the app's run.sh --"


@pytest.fixture()
def defs(tmp_path):
    text = SHELL_SH.read_text(encoding="utf-8")
    p = tmp_path / "defs.sh"
    p.write_text(text[: text.index(HANDOFF_MARKER)], encoding="utf-8")
    return p


def _ink_root(app_path, defs):
    proc = subprocess.run(
        ["bash", "-c", "source '%s' 2>/dev/null; APP_PATH='%s'; ink_ink_root" % (defs, app_path)],
        capture_output=True, text=True, timeout=30,
    )
    return proc.stdout.strip()


# --------------------------------------------------------------------------
# ink_ink_root
# --------------------------------------------------------------------------

@pytest.mark.parametrize(
    "app_path,expected",
    [
        # current layout: .ink/Jobs/<cluster>/<job>
        ("/work/x/.ink/Jobs/htcondor/vnc-2026", "/work/x/.ink"),
        # historical layout: .ink/Jobs/<job>
        ("/work/x/.ink/Jobs/asic-2026", "/work/x/.ink"),
        # deeper nesting still resolves
        ("/work/x/.ink/Jobs/a/b/c/job", "/work/x/.ink"),
    ],
)
def test_ink_ink_root_walks_up_to_the_dot_ink_dir(defs, app_path, expected):
    assert _ink_root(app_path, defs) == expected


def test_ink_ink_root_falls_back_when_there_is_no_dot_ink(defs):
    assert _ink_root("/tmp/nowhere/job", defs) == "/tmp/nowhere/job/../.."
