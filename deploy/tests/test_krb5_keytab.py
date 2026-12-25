"""xrootd krb5 keytab staging: re-deploy must be idempotent.

``fastinkctl deploy`` stages a 0600 copy of the operator's keytab before
rendering.  5.7.0 wrote that staging path back into ``answers.json``, so the
next ``--reuse`` resolved source == target and ``shutil.copy2`` raised
``SameFileError``.
"""
import importlib
import sys
from pathlib import Path

import pytest

from deploy.lib.paths import build_runtime_paths
from deploy.lib.render import build_mapping

_DEPLOY_ROOT = Path(__file__).resolve().parent.parent
if str(_DEPLOY_ROOT) not in sys.path:
    sys.path.insert(0, str(_DEPLOY_ROOT))

# The conftest keeps the stdlib cmd in sys.modules for pdb; import the local
# cmd package explicitly, then restore the stdlib module (same as
# test_build_images).
_stdlib_cmd = sys.modules.get("cmd")
sys.modules.pop("cmd", None)
try:
    _deploy = importlib.import_module("cmd.deploy")
finally:
    if _stdlib_cmd is not None:
        sys.modules["cmd"] = _stdlib_cmd

_validate = _deploy.validate_krb5_paths


@pytest.fixture
def keytab(tmp_path: Path):
    krb5_conf = tmp_path / "krb5.conf"
    krb5_conf.write_text("[libdefaults]\n", encoding="utf-8")
    source = tmp_path / "xrootd.keytab"
    source.write_bytes(b"keytab-v1")
    _, paths = build_runtime_paths(
        output_dir=tmp_path / "deploy",
        data_root=tmp_path / "data",
        enable_nginx=False,
        enable_xrootd=True,
    )
    answers = {
        "enable_krb5": True,
        "enable_xrootd": True,
        "krb5_conf_host_path": str(krb5_conf),
        "xrootd_krb5_keytab_source_path": str(source),
        "xrootd_krb5_principal": "xrootd/host.example@REALM",
    }
    return answers, paths, source


def test_redeploy_stages_keytab_and_keeps_the_source(keytab):
    answers, paths, source = keytab
    target = paths["xrootd_krb5_keytab_path"]

    _validate(answers, paths)

    assert answers["xrootd_krb5_keytab_source_path"] == str(source)
    assert target.read_bytes() == b"keytab-v1"
    assert target.stat().st_mode & 0o777 == 0o600

    # A rotated keytab is picked up again on the next --reuse.
    source.write_bytes(b"keytab-v2")
    _validate(answers, paths)
    assert target.read_bytes() == b"keytab-v2"


def test_legacy_answer_pointing_at_the_staged_copy_does_not_crash(keytab):
    answers, paths, source = keytab
    _validate(answers, paths)
    target = paths["xrootd_krb5_keytab_path"]
    # Exactly what 5.7.0 persisted: the staging path became the source.
    legacy = dict(answers, xrootd_krb5_keytab_source_path=str(target))

    notes = _validate(legacy, paths)  # must not raise SameFileError

    assert target.stat().st_mode & 0o777 == 0o600
    assert any("WARNING" in note and "rotated" in note for note in notes)


def test_empty_source_keytab_is_rejected(keytab):
    answers, paths, source = keytab
    source.write_bytes(b"")

    with pytest.raises(FileNotFoundError, match="keytab is empty"):
        _validate(answers, paths)


def test_legacy_answer_pointing_at_an_empty_placeholder_is_rejected(keytab):
    answers, paths, source = keytab
    target = paths["xrootd_krb5_keytab_path"]
    # destroy --keep-answers wipes .deploy/xrootd/; the next build_paths call
    # re-touches the placeholder and the saved 5.7.0 answer points at it.
    assert target.exists() and target.stat().st_size == 0
    legacy = dict(answers, xrootd_krb5_keytab_source_path=str(target))

    with pytest.raises(FileNotFoundError, match="keytab is empty"):
        _validate(legacy, paths)


def test_standalone_render_uses_the_source_when_nothing_was_staged(
    keytab, sample_answers, tmp_path
):
    answers, paths, source = keytab
    # build_runtime_paths() creates an empty placeholder; it is not a staging
    # copy and must not be mounted (that silently breaks krb5 xrootd auth).
    assert paths["xrootd_krb5_keytab_path"].exists()
    merged = dict(sample_answers, **answers)

    mapping = build_mapping("quickstart", merged, paths, tmp_path / "bundle")

    assert mapping["xrootd_krb5_keytab_host_path"] == str(source)


def test_render_mounts_the_staged_copy(keytab, sample_answers, tmp_path):
    answers, paths, source = keytab
    _validate(answers, paths)
    merged = dict(sample_answers, **answers)

    mapping = build_mapping("quickstart", merged, paths, tmp_path / "bundle")

    assert mapping["xrootd_krb5_keytab_host_path"] == str(
        paths["xrootd_krb5_keytab_path"]
    )
