"""Resolve the Docker base image source for build mode.

Only the base image is probed. RPM repositories and PyPI are public and are
not part of the reachability decision.
"""

from __future__ import annotations

import subprocess
import warnings
from typing import Any

from lib.types import get_bool

PUBLIC_BASE_IMAGES = {
    "init": "almalinux:9.8",
    "server": "almalinux:9.8",
    "rootbrowse": "almalinux:9.8",
    "htcondor": "htcondor/base:23.0.28-el9",
    "xrootd": "almalinux:9.8",
}

IHEP_BASE_IMAGES = {
    "init": "dockerhub.ihep.ac.cn/ink/base-almalinux:9",
    "server": "dockerhub.ihep.ac.cn/ink/base-almalinux:9",
    "rootbrowse": "dockerhub.ihep.ac.cn/ink/base-almalinux:9",
    "htcondor": "dockerhub.ihep.ac.cn/ink/base-htcondor:23.0.28-el9",
    "xrootd": "dockerhub.ihep.ac.cn/ink/base-almalinux:9",
}


def enabled_base_services(answers: dict[str, Any]) -> list[str]:
    services = ["init", "server", "rootbrowse"]
    if get_bool(answers, "enable_local_htcondor"):
        services.append("htcondor")
    if get_bool(answers, "enable_xrootd"):
        services.append("xrootd")
    return services


def image_available(ref: str, timeout: float = 5.0) -> bool:
    """True if the image is local or the registry manifest is reachable."""
    commands = (
        ["docker", "image", "inspect", ref],
        ["docker", "manifest", "inspect", ref],
    )
    for command in commands:
        try:
            result = subprocess.run(
                command,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=timeout,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired):
            continue
        if result.returncode == 0:
            return True
    return False


def resolve_base_images(
    answers: dict[str, Any],
    *,
    services: list[str] | None = None,
    probe=image_available,
) -> dict[str, str]:
    mode = str(answers.get("base_image_source", "auto")).strip().lower()
    if services is None:
        services = enabled_base_services(answers)
    services = [name for name in services if name in PUBLIC_BASE_IMAGES]
    if not services:
        return {}

    if mode == "public":
        return {name: PUBLIC_BASE_IMAGES[name] for name in services}
    if mode == "ihep":
        return {name: IHEP_BASE_IMAGES[name] for name in services}
    if mode != "auto":
        raise ValueError(f"Unsupported base_image_source: {mode}")

    if all(probe(PUBLIC_BASE_IMAGES[name]) for name in services):
        return {name: PUBLIC_BASE_IMAGES[name] for name in services}
    if all(probe(IHEP_BASE_IMAGES[name]) for name in services):
        return {name: IHEP_BASE_IMAGES[name] for name in services}

    warnings.warn(
        "Neither public nor IHEP base images are reachable; "
        "falling back to the Dockerfile public defaults. "
        "Set base_image_source=public|ihep to silence this warning.",
        UserWarning,
        stacklevel=2,
    )
    return {name: PUBLIC_BASE_IMAGES[name] for name in services}
