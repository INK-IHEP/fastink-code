from pathlib import Path

from deploy.lib.paths import build_runtime_paths


def test_xrootd_data_dir_can_live_outside_the_deploy_dir(tmp_path: Path) -> None:
    """The bind-mount source must survive a wipe of the deploy output dir."""
    override = tmp_path / "persist" / "xrootd"
    _, paths = build_runtime_paths(
        output_dir=tmp_path / "out",
        data_root=tmp_path / "data",
        enable_nginx=False,
        enable_xrootd=True,
        xrootd_data_dir=override,
    )
    assert paths["xrootd_data_dir"] == override.resolve()


def test_xrootd_data_dir_defaults_under_data_root(tmp_path: Path) -> None:
    _, paths = build_runtime_paths(
        output_dir=tmp_path / "out",
        data_root=tmp_path / "data",
        enable_nginx=False,
        enable_xrootd=True,
    )
    assert paths["xrootd_data_dir"] == (tmp_path / "data" / "xrootd").resolve()
