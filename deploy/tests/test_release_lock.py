"""Release lockfile: parsing, fallbacks, and payload construction."""
import json
from pathlib import Path

import pytest
import yaml

from deploy.lib.release_lock import (
    IMAGES,
    REPOS,
    build_lock,
    image_tag,
    load_release_lock,
    lockfile_path,
    repo_ref,
    resolve_repo_shas,
    validate_lock,
    write_release_lock,
)

LOCK_SAMPLE = {
    "version": "5.7.0",
    "created": "2026-10-24T00:00:00+00:00",
    "repos": {
        "fastink-dev": "a" * 40,
        "fastink-plugins-ihep": "b" * 40,
        "fastink-plugins-ihep-self-service": "c" * 40,
    },
    "images": {
        "server": "5.7.0",
        "cron": "5.7.0",
        "rootbrowse": "5.7.0",
        "init": "5.7.0",
        "htcondor": "5.7.0",
        "xrootd": "5.7.0",
    },
}


def _write_lock(code_dir: Path, payload: dict) -> Path:
    path = lockfile_path(code_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(payload), encoding="utf-8")
    return path


def test_missing_lockfile_returns_none(tmp_path: Path) -> None:
    assert load_release_lock(tmp_path) is None


def test_load_valid_lockfile(tmp_path: Path) -> None:
    _write_lock(tmp_path, LOCK_SAMPLE)
    assert load_release_lock(tmp_path) == LOCK_SAMPLE


def test_checked_in_lockfile_is_complete() -> None:
    """The lock committed on main must parse and cover every repo/image.

    A missing key only fails later, inside deploy.sh (``validate_lock``);
    catching it in the MR that edits the file is cheaper.
    """
    repo_root = Path(__file__).resolve().parents[2]
    lock = load_release_lock(repo_root)
    assert lock is not None
    assert validate_lock(lock) == []
    for image in IMAGES:
        # Locks written before xrootd started following the release tag carry
        # its own tag; new locks (build_lock below) use the version for all.
        if image == "xrootd":
            assert lock["images"][image]
        else:
            assert lock["images"][image] == lock["version"]


def test_lockfile_requires_version(tmp_path: Path) -> None:
    path = lockfile_path(tmp_path)
    path.parent.mkdir(parents=True)
    path.write_text("repos: {}\n", encoding="utf-8")
    with pytest.raises(ValueError, match="missing 'version'"):
        load_release_lock(tmp_path)


def test_lockfile_rejects_non_mapping(tmp_path: Path) -> None:
    path = lockfile_path(tmp_path)
    path.parent.mkdir(parents=True)
    path.write_text("- a\n- b\n", encoding="utf-8")
    with pytest.raises(ValueError, match="expected a mapping"):
        load_release_lock(tmp_path)


def test_lockfile_rejects_bad_repos(tmp_path: Path) -> None:
    path = lockfile_path(tmp_path)
    path.parent.mkdir(parents=True)
    path.write_text("version: '1.0.0'\nrepos: [a]\n", encoding="utf-8")
    with pytest.raises(ValueError, match="'repos' must be a mapping"):
        load_release_lock(tmp_path)


def test_repo_ref_and_image_tag_fallbacks() -> None:
    assert repo_ref(LOCK_SAMPLE, "fastink-dev", "main") == "a" * 40
    assert repo_ref(LOCK_SAMPLE, "unknown-repo", "main") == "main"
    assert repo_ref(None, "fastink-dev", "main") == "main"
    assert image_tag(LOCK_SAMPLE, "server", "latest") == "5.7.0"
    assert image_tag(LOCK_SAMPLE, "xrootd", "latest") == "5.7.0"
    assert image_tag(LOCK_SAMPLE, "missing-image", "latest") == "latest"
    assert image_tag(None, "server", "latest") == "latest"


def test_resolve_repo_shas_uses_overrides_and_resolver() -> None:
    calls: list[tuple[str, str]] = []

    def fake_resolver(url: str, ref: str) -> str:
        calls.append((url, ref))
        return "d" * 40

    shas = resolve_repo_shas(
        "https://example.test/INK",
        "main",
        overrides={"fastink-dev": "https://mirror.test/dev.git"},
        resolver=fake_resolver,
    )
    assert set(shas) == set(REPOS)
    assert all(sha == "d" * 40 for sha in shas.values())
    assert ("https://mirror.test/dev.git", "main") in calls
    assert ("https://example.test/INK/plugins/fastink-plugins-ihep.git", "main") in calls
    assert (
        "https://example.test/INK/plugins/fastink-plugins-ihep-self-service.git",
        "main",
    ) in calls


def test_resolve_fastink_dev_uses_deployment_project_path() -> None:
    calls: list[tuple[str, str]] = []

    def fake_resolver(url: str, ref: str) -> str:
        calls.append((url, ref))
        return "a" * 40

    shas = resolve_repo_shas(
        "https://example.test/INK",
        "main",
        resolver=fake_resolver,
        repos=("fastink-dev",),
    )

    assert calls == [("https://example.test/INK/fastink-deploy.git", "main")]
    assert shas == {"fastink-dev": "a" * 40}


def test_build_lock_shape_is_deterministic() -> None:
    payload = build_lock(
        "5.7.0",
        {
            "fastink-plugins-ihep": "b" * 40,
            "fastink-dev": "a" * 40,
            "fastink-plugins-ihep-self-service": "c" * 40,
        },
        "5.7.0",
        created="2026-10-24T00:00:00+00:00",
    )
    assert payload["version"] == "5.7.0"
    assert payload["created"] == "2026-10-24T00:00:00+00:00"
    assert list(payload["repos"]) == sorted(payload["repos"])
    assert set(payload["images"]) == set(IMAGES)
    assert payload["images"]["xrootd"] == "5.7.0"
    assert payload["images"]["server"] == "5.7.0"
    assert set(payload) == {"version", "created", "repos", "images"}
    assert set(payload["repos"]) == set(REPOS)


def test_write_release_lock_roundtrip(tmp_path: Path) -> None:
    payload = build_lock("5.7.0", {}, "5.7.0")
    out = write_release_lock(lockfile_path(tmp_path), payload)
    assert json.loads(json.dumps(load_release_lock(tmp_path))) == json.loads(
        json.dumps(payload)
    )
    assert out.name == "release.lock.yml"


def test_lockfile_rejects_malformed_yaml(tmp_path: Path) -> None:
    path = lockfile_path(tmp_path)
    path.parent.mkdir(parents=True)
    path.write_text("version: '1.0.0\nrepos: [", encoding="utf-8")
    with pytest.raises(yaml.YAMLError):
        load_release_lock(tmp_path)


def test_validate_lock_reports_every_missing_entry() -> None:
    assert validate_lock(LOCK_SAMPLE) == []
    missing = validate_lock({"version": "1.0.0", "repos": {}, "images": {}})
    assert "repos.fastink-dev" in missing
    assert "images.xrootd" in missing
    assert len(missing) == len(REPOS) + len(IMAGES)


def test_build_lock_created_defaults_to_now() -> None:
    first = build_lock("5.7.0", {}, "5.7.0")
    second = build_lock("5.7.0", {}, "5.7.0")
    assert first["created"].startswith("20")
    assert first["created"] <= second["created"]


# ---------------------------------------------------------------- CLI-level


def _make_repo(path: Path) -> str:
    import subprocess

    subprocess.run(["git", "init", "-q", str(path)], check=True)
    subprocess.run(["git", "-C", str(path), "checkout", "-q", "-b", "main"], check=True)
    (path / "README").write_text("x", encoding="utf-8")
    subprocess.run(["git", "-C", str(path), "add", "."], check=True)
    subprocess.run(
        ["git", "-C", str(path), "-c", "user.email=t@t", "-c", "user.name=t",
         "commit", "-qm", "init"],
        check=True,
    )
    return subprocess.check_output(
        ["git", "-C", str(path), "rev-parse", "HEAD"], text=True
    ).strip()


def _run_cli(tmp_path: Path, *args: str):
    import subprocess
    import sys

    repo_root = Path(__file__).resolve().parents[2]
    return subprocess.run(
        [sys.executable, "deploy/bin/release_lock.py", *args],
        cwd=repo_root,
        text=True,
        capture_output=True,
    )


def test_cli_generates_lock_from_repo_overrides(tmp_path: Path) -> None:
    shas = {name: _make_repo(tmp_path / name) for name in REPOS}
    out = tmp_path / "release.lock.yml"
    args = ["--version", "5.7.0", "--out", str(out)]
    for name in REPOS:
        args += ["--repo-url", f"{name}={tmp_path / name}"]
    result = _run_cli(tmp_path, *args)
    assert result.returncode == 0, result.stderr
    lock = yaml.safe_load(out.read_text(encoding="utf-8"))
    assert lock["version"] == "5.7.0"
    assert lock["repos"] == shas
    assert lock["images"]["server"] == "5.7.0"
    assert lock["images"]["xrootd"] == "5.7.0"


def test_cli_refuses_same_version_without_force(tmp_path: Path) -> None:
    for name in REPOS:
        _make_repo(tmp_path / name)
    out = tmp_path / "release.lock.yml"
    base = ["--version", "5.7.0", "--out", str(out)]
    for name in REPOS:
        base += ["--repo-url", f"{name}={tmp_path / name}"]
    assert _run_cli(tmp_path, *base).returncode == 0
    again = _run_cli(tmp_path, *base)
    assert again.returncode == 1
    assert "already pins" in again.stderr
    forced = _run_cli(tmp_path, *base, "--force")
    assert forced.returncode == 0


def test_cli_rejects_bad_version_and_repo_url(tmp_path: Path) -> None:
    assert _run_cli(tmp_path, "--version", "v5", "--out", str(tmp_path / "x.yml")).returncode == 2
    bad_url = _run_cli(
        tmp_path, "--version", "5.7.0", "--out", str(tmp_path / "x.yml"),
        "--repo-url", "no-equals-sign",
    )
    assert bad_url.returncode == 2


def test_cli_fails_when_branch_is_missing(tmp_path: Path) -> None:
    for name in REPOS:
        _make_repo(tmp_path / name)
    out = tmp_path / "release.lock.yml"
    args = ["--version", "5.7.0", "--out", str(out), "--repo-ref", "release/nope"]
    for name in REPOS:
        args += ["--repo-url", f"{name}={tmp_path / name}"]
    result = _run_cli(tmp_path, *args)
    assert result.returncode == 1
    assert not out.exists()


def test_cli_xrootd_follows_the_release(tmp_path: Path) -> None:
    for name in REPOS:
        _make_repo(tmp_path / name)
    out = tmp_path / "release.lock.yml"
    base = ["--version", "5.7.0", "--out", str(out)]
    for name in REPOS:
        base += ["--repo-url", f"{name}={tmp_path / name}"]
    assert _run_cli(tmp_path, *base).returncode == 0
    lock = yaml.safe_load(out.read_text(encoding="utf-8"))
    assert lock["images"]["xrootd"] == "5.7.0"


def test_inject_ci_token_encodes_and_skips(monkeypatch) -> None:
    from deploy.lib.release_lock import inject_ci_token

    assert inject_ci_token("https://host/INK", "a b/c") == (
        "https://gitlab-ci-token:a%20b%2Fc@host/INK"
    )
    assert inject_ci_token("https://user:pw@host/INK", "tok") == "https://user:pw@host/INK"
    assert inject_ci_token("git@host:INK", "tok") == "git@host:INK"
    assert inject_ci_token("https://host/INK", None) == "https://host/INK"


def test_ls_remote_sha_errors_on_missing_ref(monkeypatch) -> None:
    import subprocess as sp

    from deploy.lib.release_lock import ls_remote_sha

    monkeypatch.setattr(sp, "check_output", lambda *a, **k: "")
    with pytest.raises(RuntimeError, match="not found"):
        ls_remote_sha("https://host/repo.git", "main")
