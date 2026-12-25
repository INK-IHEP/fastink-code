"""Release lockfile: pin every repo and image tag for one released version.

The lockfile lives in fastink-code at ``deploy/release.lock.yml`` and is
committed before the release tag is cut, so the tag carries the exact
commits the deployment ran with. Rollback reads it instead of guessing
from ``main``.

Missing lockfile means a version released before this mechanism existed
(<= 5.6.1); callers fall back to their old defaults.
"""
from __future__ import annotations

import datetime as dt
import subprocess
from pathlib import Path
from typing import Any, Callable, Iterable
from urllib.parse import quote

import yaml

LOCKFILE_NAME = "release.lock.yml"

# fastink-code is referenced by the release tag itself, not by a sha: the
# lockfile is committed inside the tagged commit, so it cannot name its own
# sha without a circular dependency.
REPOS = (
    "fastink-dev",
    "fastink-plugins-ihep",
    "fastink-plugins-ihep-self-service",
)

# Keep historical lock keys stable while resolving the repos at their new paths.
REPO_PROJECT_PATHS = {
    "fastink-dev": "fastink-deploy",
    "fastink-plugins-ihep": "plugins/fastink-plugins-ihep",
    "fastink-plugins-ihep-self-service": "plugins/fastink-plugins-ihep-self-service",
}

IMAGES = ("server", "cron", "rootbrowse", "init", "htcondor", "xrootd")

# A present lockfile is an exact-pin contract: every entry is mandatory.
REQUIRED_REPOS = REPOS
REQUIRED_IMAGES = IMAGES


def validate_lock(lock: dict[str, Any]) -> list[str]:
    """Return the required entries missing from a lockfile (empty = valid)."""
    repos = lock.get("repos") or {}
    images = lock.get("images") or {}
    missing = [f"repos.{name}" for name in REQUIRED_REPOS if not repos.get(name)]
    missing += [f"images.{name}" for name in REQUIRED_IMAGES if not images.get(name)]
    return missing


def lockfile_path(code_dir: Path) -> Path:
    return Path(code_dir) / "deploy" / LOCKFILE_NAME


def load_release_lock(code_dir: Path) -> dict[str, Any] | None:
    """Load the lockfile for a checked-out fastink-code tree, or None."""
    path = lockfile_path(code_dir)
    if not path.is_file():
        return None
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"{path}: expected a mapping, got {type(data).__name__}")
    if not data.get("version"):
        raise ValueError(f"{path}: missing 'version'")
    repos = data.get("repos")
    if repos is not None and not isinstance(repos, dict):
        raise ValueError(f"{path}: 'repos' must be a mapping")
    images = data.get("images")
    if images is not None and not isinstance(images, dict):
        raise ValueError(f"{path}: 'images' must be a mapping")
    return data


def repo_ref(lock: dict[str, Any] | None, repo: str, fallback: str) -> str:
    """Pinned ref for ``repo`` or ``fallback`` when the lock has no entry."""
    value = ((lock or {}).get("repos") or {}).get(repo)
    return str(value) if value else fallback


def image_tag(lock: dict[str, Any] | None, image: str, fallback: str) -> str:
    """Pinned tag for ``image`` or ``fallback`` when the lock has no entry."""
    value = ((lock or {}).get("images") or {}).get(image)
    return str(value) if value else fallback


def inject_ci_token(git_base: str, token: str | None) -> str:
    """Inject a CI job token into an https base so ls-remote authenticates."""
    if not token or not git_base.startswith("https://") or "@" in git_base:
        return git_base
    return git_base.replace(
        "https://", f"https://gitlab-ci-token:{quote(token, safe='')}@", 1
    )


def ls_remote_sha(git_url: str, ref: str) -> str:
    """Resolve a branch to its commit sha without cloning."""
    output = subprocess.check_output(
        ["git", "ls-remote", git_url, f"refs/heads/{ref}"],
        text=True,
        stderr=subprocess.PIPE,
    )
    for line in output.splitlines():
        sha, _, name = line.partition("\t")
        if name == f"refs/heads/{ref}":
            return sha
    raise RuntimeError(f"{git_url}: branch {ref!r} not found")


def resolve_repo_shas(
    git_base: str,
    repo_ref: str,
    overrides: dict[str, str] | None = None,
    resolver: Callable[[str, str], str] = ls_remote_sha,
    repos: Iterable[str] = REPOS,
) -> dict[str, str]:
    """Commit sha of every companion repo at ``repo_ref``."""
    overrides = overrides or {}
    shas: dict[str, str] = {}
    for repo in repos:
        project_path = REPO_PROJECT_PATHS.get(repo, repo)
        url = overrides.get(repo, f"{git_base}/{project_path}.git")
        shas[repo] = resolver(url, repo_ref)
    return shas


def build_lock(
    version: str,
    repo_shas: dict[str, str],
    image_tag_value: str,
    created: str | None = None,
) -> dict[str, Any]:
    """Assemble the lockfile payload in a deterministic shape."""
    images = {name: image_tag_value for name in IMAGES}
    return {
        "version": version,
        "created": created
        or dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat(),
        "repos": dict(sorted(repo_shas.items())),
        "images": dict(sorted(images.items())),
    }


def write_release_lock(path: Path, payload: dict[str, Any]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        yaml.safe_dump(payload, sort_keys=False, default_flow_style=False),
        encoding="utf-8",
    )
    return path
