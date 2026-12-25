#!/usr/bin/env python3
"""Write deploy/release.lock.yml for the version about to be released.

Run from the fastink-code checkout, on main, before creating the release
tag (``--force`` is required once main already carries a lock for that
version)::

    python3 deploy/bin/release_lock.py --version X.Y.Z --force

The generated file records the commit sha of every companion repo (resolved
via ``git ls-remote``, no clone needed) and the image tags the release
publishes, then gets committed and tagged with the release.

Every image, xrootd included, is tagged with the release version: the xrootd
image is rebuilt uncached on each release so it carries the current EPEL
xrootd build.
"""
from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from lib.release_lock import (  # noqa: E402
    build_lock,
    lockfile_path,
    inject_ci_token,
    resolve_repo_shas,
    write_release_lock,
)

GIT_BASE_DEFAULT = "https://code.ihep.ac.cn/INK"
VERSION_RE = re.compile(r"^\d+\.\d+\.\d+$")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Write deploy/release.lock.yml for a release."
    )
    parser.add_argument("--version", required=True, help="release version, e.g. 5.7.0")
    parser.add_argument(
        "--repo-ref",
        default="main",
        help="branch the companion repos are pinned at (default: main)",
    )
    parser.add_argument("--git-base", default=GIT_BASE_DEFAULT)
    parser.add_argument(
        "--image-tag",
        default=None,
        help="tag for the fastink-* images (default: --version)",
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=None,
        help="output path (default: <repo>/deploy/release.lock.yml)",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="rewrite an existing lockfile that already pins this version",
    )
    parser.add_argument(
        "--repo-url",
        action="append",
        default=[],
        metavar="NAME=URL",
        help="override the clone URL for one repo (repeatable)",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if not VERSION_RE.match(args.version):
        print(
            f"error: --version must look like X.Y.Z, got {args.version!r}",
            file=sys.stderr,
        )
        return 2

    repo_root = Path(__file__).resolve().parents[2]
    out = args.out or lockfile_path(repo_root)
    previous = yaml.safe_load(out.read_text(encoding="utf-8")) if out.is_file() else None
    if previous is not None and not isinstance(previous, dict):
        previous = None

    if previous and previous.get("version") == args.version and not args.force:
        print(
            f"error: {out} already pins {args.version}; pass --force to rewrite",
            file=sys.stderr,
        )
        return 1

    overrides: dict[str, str] = {}
    for item in args.repo_url:
        name, sep, url = item.partition("=")
        if not sep:
            print(f"error: --repo-url expects NAME=URL, got {item!r}", file=sys.stderr)
            return 2
        overrides[name] = url

    try:
        repo_shas = resolve_repo_shas(
            inject_ci_token(
                args.git_base,
                os.environ.get("CI_JOB_TOKEN") or os.environ.get("RELEASE_GIT_TOKEN"),
            ),
            args.repo_ref,
            overrides,
        )
    except (RuntimeError, OSError, subprocess.CalledProcessError) as exc:
        print(f"error: resolving repo refs failed: {exc}", file=sys.stderr)
        return 1

    for repo, sha in sorted(repo_shas.items()):
        print(f"{repo}: {sha} ({args.repo_ref})")

    payload = build_lock(
        args.version,
        repo_shas,
        args.image_tag or args.version,
    )
    write_release_lock(out, payload)
    print(f"wrote {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
