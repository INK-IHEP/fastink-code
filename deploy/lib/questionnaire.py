#!/usr/bin/env python3
"""Interactive questionnaire and answer-collection for FastINK deployment.

Handles all user-facing prompts and default answer construction,
extracted from cmd/deploy.py to keep the deploy orchestration focused
on the deployment workflow rather than input collection.

Functions here produce answer dicts that are consumed by lib.defaults,
lib.paths, and lib.render.
"""

import json
import os
import getpass
import secrets
import sys
import re
from pathlib import Path
from typing import Optional

from lib import cli_ui
from lib.defaults import (
    default_answers,
    default_image_answers,
    normalize_answers,
    parse_override_value,
)
from lib.paths import build_runtime_paths
from lib.types import get_bool


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def ensure_default_extra_mounts_file(deploy_dir: Path) -> Path:
    """Create extra-mounts.txt with the default mount if it doesn't exist."""
    path = deploy_dir / "extra-mounts.txt"
    path.parent.mkdir(parents=True, exist_ok=True)
    if not path.exists():
        path.write_text("/home/:/home/\n", encoding="utf-8")
    return path


def detect_deploy_user() -> str:
    """Best-effort login name of the person running the installer.

    Used as the default initial admin so a quickstart deploy grants admin
    to the deployer instead of leaving only the (often password-locked)
    root account. SUDO_USER wins so `sudo fastinkctl` seeds the real user.
    """
    sudo_user = os.environ.get("SUDO_USER", "").strip()
    if sudo_user and sudo_user != "root":
        return sudo_user
    try:
        name = getpass.getuser()
    except Exception:
        return ""
    return "" if name == "root" else name


def default_htcondor_internal_domain(host_name: str, fallback: str) -> str:
    """Derive the HTCondor internal domain suffix from a fully-qualified host name."""
    host_name = host_name.strip()
    if "." not in host_name:
        return fallback
    suffix = ".".join(part for part in host_name.split(".")[1:] if part)
    return suffix or fallback


def finalize_mount_answers(answers: dict[str, object], deploy_dir: Path) -> dict[str, object]:
    """Ensure extra_mounts_file is set when xrootd or local htcondor is enabled."""
    if (
        get_bool(answers, "enable_xrootd") or get_bool(answers, "enable_local_htcondor")
    ) and not str(answers.get("extra_mounts_file") or "").strip():
        answers["extra_mounts_file"] = str(ensure_default_extra_mounts_file(deploy_dir).resolve())
    return answers


def annotate_runtime_asset_paths(paths: dict[str, Path]) -> None:
    """Resolve and fill in SSH key paths based on the keys directory."""
    server_private_key = Path(
        paths.get("server_ssh_private_key_path", paths["keys_dir"] / "ssh-client" / "id_rsa")
    ).resolve()
    paths["server_ssh_private_key_path"] = server_private_key
    paths["server_ssh_public_key_path"] = (server_private_key.parent / "id_rsa.pub").resolve()
    paths["rootbrowse_authorized_keys_path"] = Path(
        paths.get("rootbrowse_authorized_keys_path", paths["keys_dir"] / "rootbrowse_authorized_keys")
    ).resolve()


# ---------------------------------------------------------------------------
# Answer I/O
# ---------------------------------------------------------------------------


def load_answers_from_file(path: Path, deploy_dir: Path) -> dict[str, object]:
    """Load and normalize answers from an arbitrary JSON file path."""
    if not path.exists():
        cli_ui.error(f"Answers file not found: {path}")
        sys.exit(1)
    try:
        answers = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        cli_ui.error(f"Failed to parse answers file {path}: {exc}")
        sys.exit(1)
    if not isinstance(answers, dict):
        cli_ui.error(f"Failed to parse answers file {path}: root must be a JSON object")
        sys.exit(1)
    finalize_mount_answers(answers, deploy_dir)
    profile = str(answers.get("profile", "quickstart"))
    return normalize_answers(answers, profile=profile, deploy_dir=deploy_dir)


def load_saved_answers(deploy_dir: Path) -> dict[str, object]:
    """Load and normalize saved answers from .deploy/answers.json."""
    return load_answers_from_file(deploy_dir / "answers.json", deploy_dir)


def try_load_saved_answers(deploy_dir: Path) -> Optional[dict[str, object]]:
    """Load saved answers, returning None instead of exiting on error."""
    try:
        return load_saved_answers(deploy_dir)
    except SystemExit:
        return None


def apply_overrides(answers: dict[str, object], overrides: list[str]) -> dict[str, object]:
    """Apply --set KEY=VALUE CLI overrides to an answer dict."""
    for override in overrides:
        if "=" not in override:
            cli_ui.error(f"Invalid --set override: {override} (expected KEY=VALUE)")
            sys.exit(1)
        key, value = override.split("=", 1)
        answers[key] = parse_override_value(key, value)
        cli_ui.info(f"[override] {key} = {answers[key]}")
    return answers


# ---------------------------------------------------------------------------
# Path construction from answers
# ---------------------------------------------------------------------------


def build_paths_from_answers(answers: dict[str, object], deploy_dir: Path) -> dict[str, Path]:
    """Construct runtime paths dict from normalized answers.

    Passes None for db_data_dir, redis_data_dir, plugins_dir, keys_dir,
    and preload_*_dir — these match build_runtime_paths() internal
    defaults.  etc_init_dir and tmp_dir are explicitly set to
    data_root-relative paths (not the default output_dir/runtime/).
    """
    _, paths = build_runtime_paths(
        output_dir=deploy_dir,
        data_root=Path(answers["data_root"]),
        enable_nginx=get_bool(answers, "enable_nginx"),
        enable_xrootd=get_bool(answers, "enable_xrootd"),
        etc_init_dir=Path(answers["data_root"]) / "etc-init",
        tmp_dir=Path(answers["data_root"]) / "tmp",
        server_log_dir=Path(answers["server_log_dir"]).resolve() if answers.get("server_log_dir") else None,
    )
    annotate_runtime_asset_paths(paths)
    return paths


# ---------------------------------------------------------------------------
# Preparation notes
# ---------------------------------------------------------------------------


def print_preparation_notes(deploy_dir: Path) -> None:
    """Print a summary of items to prepare before the interactive questionnaire."""
    extra_mounts_path = deploy_dir / "extra-mounts.txt"
    cli_ui.step("Preparation notes")
    cli_ui.info("Prepare these items before continuing if your deployment needs them:")
    cli_ui.info(f"Optional extra mount list file (one mount per line): {extra_mounts_path}")
    cli_ui.info("  Format: /host/path:/container/path or /host/path:/container/path:ro")
    cli_ui.info("  These mounts are applied to fastink-server, fastink-redis-cron, fastink-rootbrowse, fastink-xrootd, and fastink-htcondor when enabled.")
    cli_ui.info(f"Optional plugin source or packages under: {deploy_dir / 'plugins'}")
    cli_ui.info(f"Optional preload scripts under: {deploy_dir / 'preload'}")
    cli_ui.info("Optional existing TLS certificate and private key if you do not want a self-signed certificate.")
    cli_ui.info("If Kerberos is enabled, prepare a host krb5.conf path to mount into containers.")
    cli_ui.info("If both Kerberos and xrootd are enabled, prepare the xrootd service keytab path and xrootd service principal.")
    if (deploy_dir / "answers.json").exists():
        cli_ui.info("During the interactive questionnaire, type 'r' to reuse the saved value from .deploy/answers.json.")


# ---------------------------------------------------------------------------
# Quickstart answers
# ---------------------------------------------------------------------------


def build_quickstart_answers(
    defaults: dict[str, object],
    deploy_dir: Path,
    previous_answers: Optional[dict[str, object]] = None,
) -> dict[str, object]:
    """Build a full answer dict for the quickstart profile (no interactive prompts).

    Secrets are reused from previous_answers when present: the MariaDB data
    directory keeps the passwords it was first initialized with (the image
    entrypoint ignores MYSQL_* env vars on a non-empty datadir), so a re-run
    over a partially deployed stack must keep the saved secrets — freshly
    generated ones would leave the server unable to authenticate to the
    surviving database.
    """
    admin_username = detect_deploy_user()
    cli_ui.step("Quickstart profile")
    cli_ui.summary_table([
        ("Project", str(defaults["project_name"])),
        ("Host", f'{defaults["host_name"]}:{defaults["host_port"]}'),
        ("Data directory", str(defaults["data_root"])),
        ("Images", "pull (official)"),
        ("Services", "db, redis, server, cron, rootbrowse, xrootd, htcondor, accounts-sync"),
        ("nginx", "off"),
        ("Kerberos", "off"),
        ("Host Slurm", "off"),
        ("Token enforcement", "on (security_access)"),
        ("Initial admin", admin_username or "(root only)"),
        ("Database name", str(defaults["db_name"])),
        ("Database user", str(defaults["db_user"])),
    ])
    print()

    def saved_secret(key: str, generate) -> str:
        value = previous_answers.get(key) if previous_answers else None
        return str(value) if value else generate()

    skeleton = _build_answer_skeleton(defaults)
    skeleton.update({
        "profile": "quickstart",
        "image_source": "pull",
        "schedd_host": "schedd@fastink-htcondor",
        "cm_host": "fastink-htcondor",
        "workers": 1,
        "ink_production": False,
        "init_database": True,
        "admin_username": admin_username,
        "db_root_password": saved_secret("db_root_password", lambda: secrets.token_urlsafe(18)),
        "db_password": saved_secret("db_password", lambda: secrets.token_urlsafe(18)),
        "redis_password": saved_secret("redis_password", lambda: secrets.token_urlsafe(18)),
        "file_share_jwt_secret": saved_secret("file_share_jwt_secret", lambda: secrets.token_hex(32)),
        "extra_mounts_file": str(ensure_default_extra_mounts_file(deploy_dir).resolve()),
        "nginx_cert_source_path": "",
        "nginx_key_source_path": "",
        "nginx_real_ip_from": "",
    })
    return normalize_answers(skeleton, profile="quickstart", deploy_dir=deploy_dir)


# ---------------------------------------------------------------------------
# Custom (interactive) answers
# ---------------------------------------------------------------------------


def _principal_realm(principal: str) -> str:
    """Realm suffix of a Kerberos principal, or "" when there is none."""
    return principal.rsplit("@", 1)[1].strip() if "@" in principal else ""


def _krb5_conf_default_realm(conf_path: str) -> str:
    """Best-effort ``default_realm`` lookup in a host krb5.conf."""
    try:
        with open(Path(conf_path).expanduser(), encoding="utf-8", errors="ignore") as fh:
            for line in fh:
                match = re.match(r"\s*default_realm\s*=\s*(\S+)", line)
                if match:
                    # MIT krb5.conf allows a quoted value; keep the realm only.
                    return match.group(1).strip('"')
    except OSError:
        pass
    return ""


def collect_answers_custom(previous_answers: Optional[dict[str, object]], deploy_dir: Path) -> dict[str, object]:
    """Run the interactive questionnaire for the custom profile."""
    defaults = default_answers("custom", deploy_dir)

    def r(key: str):
        """Reuse helper — return previous answer value if available."""
        if previous_answers and key in previous_answers:
            return previous_answers[key]
        return None

    cli_ui.step("Choose image source")
    image_source = cli_ui.choice_prompt(
        "Image source",
        ["build", "pull"],
        str(defaults["image_source"]),
        str(r("image_source")) if r("image_source") else None,
    )
    image_defaults = default_image_answers(image_source)
    base_image_source = str(defaults["base_image_source"])
    build_flavor = str(defaults["build_flavor"])
    if image_source == "build":
        base_image_source = cli_ui.choice_prompt(
            "Base image source",
            ["auto", "public", "ihep"],
            str(defaults["base_image_source"]),
            str(r("base_image_source")) if r("base_image_source") else None,
        )
        build_flavor = cli_ui.choice_prompt(
            "Build flavor (AFS/Slurm packages)",
            ["public", "ihep"],
            str(defaults["build_flavor"]),
            str(r("build_flavor")) if r("build_flavor") else None,
        )

    image_label = "tag" if image_source == "build" else "reference"
    server_image = cli_ui.text_prompt(f"Server image {image_label}", str(image_defaults["server_image"]), str(r("server_image")) if r("server_image") else None)
    cron_image = cli_ui.text_prompt(f"Cron image {image_label}", str(image_defaults["cron_image"]), str(r("cron_image")) if r("cron_image") else None)
    rootbrowse_image = cli_ui.text_prompt(f"Rootbrowse image {image_label}", str(image_defaults["rootbrowse_image"]), str(r("rootbrowse_image")) if r("rootbrowse_image") else None)
    xrootd_image = cli_ui.text_prompt("Xrootd image reference", str(image_defaults["xrootd_image"]), str(r("xrootd_image")) if r("xrootd_image") else None)
    db_image = cli_ui.text_prompt("MariaDB image reference", str(image_defaults["db_image"]), str(r("db_image")) if r("db_image") else None)
    redis_image = cli_ui.text_prompt("Redis image reference", str(image_defaults["redis_image"]), str(r("redis_image")) if r("redis_image") else None)
    nginx_image = cli_ui.text_prompt("Nginx image reference (when enabled)", str(image_defaults["nginx_image"]), str(r("nginx_image")) if r("nginx_image") else None)
    htcondor_image_default = str(image_defaults["htcondor_image"])

    cli_ui.step("Basic deployment settings")
    project_name = cli_ui.text_prompt("Compose project name", str(defaults["project_name"]), str(r("project_name")) if r("project_name") else None)
    data_root = Path(
        cli_ui.text_prompt(
            "Data directory",
            str(defaults["data_root"]),
            str(r("data_root")) if r("data_root") else None,
        )
    ).resolve()
    enable_nginx = cli_ui.confirm_prompt("Enable nginx HTTPS reverse proxy", bool(defaults["enable_nginx"]), bool(r("enable_nginx")) if r("enable_nginx") is not None else None)
    enable_xrootd = cli_ui.confirm_prompt("Enable xrootd service container", bool(defaults["enable_xrootd"]), bool(r("enable_xrootd")) if r("enable_xrootd") is not None else None)
    xrootd_trace = str(defaults["xrootd_trace"])
    xrootd_export_stage = bool(defaults["xrootd_export_stage"])
    if enable_xrootd:
        xrootd_trace = cli_ui.text_prompt(
            "XRootD trace (empty = off, e.g. 'all debug')",
            str(defaults["xrootd_trace"]),
            str(r("xrootd_trace")) if r("xrootd_trace") else None,
        )
        xrootd_export_stage = cli_ui.confirm_prompt(
            "Enable xrootd export stage",
            bool(defaults["xrootd_export_stage"]),
            bool(r("xrootd_export_stage")) if r("xrootd_export_stage") is not None else None,
        )
    enable_krb5 = cli_ui.confirm_prompt(
        "Enable Kerberos",
        bool(defaults["enable_krb5"]),
        bool(r("enable_krb5")) if r("enable_krb5") is not None else None,
    )
    enable_local_htcondor = cli_ui.confirm_prompt("Enable local HTCondor all-in-one container", bool(defaults["enable_local_htcondor"]), bool(r("enable_local_htcondor")) if r("enable_local_htcondor") is not None else None)
    enable_host_slurm_client = cli_ui.confirm_prompt(
        "Expose host Slurm client config and munge socket",
        bool(defaults["enable_host_slurm_client"]),
        bool(r("enable_host_slurm_client")) if r("enable_host_slurm_client") is not None else None,
    )
    enable_accounts_sync = cli_ui.confirm_prompt(
        "Enable host account sync container (replicate host passwd/shadow into service containers)",
        bool(defaults.get("enable_accounts_sync", False)),
        bool(r("enable_accounts_sync")) if r("enable_accounts_sync") is not None else None,
    )
    htcondor_image = htcondor_image_default
    if enable_local_htcondor:
        htcondor_image = cli_ui.text_prompt(f"HTCondor image {image_label}", htcondor_image_default, str(r("htcondor_image")) if r("htcondor_image") else None)
    host_name = cli_ui.text_prompt("Public host name", str(defaults["host_name"]), str(r("host_name")) if r("host_name") else None)
    admin_username = cli_ui.text_prompt(
        "Initial admin username (granted admin permission; enter 'root' for root-only)",
        detect_deploy_user(),
        str(r("admin_username")) if r("admin_username") is not None else None,
    )
    htcondor_internal_domain = cli_ui.text_prompt(
        "HTCondor internal domain",
        default_htcondor_internal_domain(str(host_name), str(defaults["htcondor_internal_domain"])),
        str(r("htcondor_internal_domain")) if r("htcondor_internal_domain") else None,
    )
    host_port_default = 443 if enable_nginx and int(defaults["host_port"]) == 8000 else int(defaults["host_port"])
    host_port = cli_ui.int_prompt("Public HTTPS port" if enable_nginx else "Public port", host_port_default, int(r("host_port")) if r("host_port") is not None else None)
    rootbrowse_port = cli_ui.int_prompt("Rootbrowse port", int(defaults["rootbrowse_port"]), int(r("rootbrowse_port")) if r("rootbrowse_port") is not None else None)
    xrootd_port = cli_ui.int_prompt("Xrootd port", int(defaults["xrootd_port"]), int(r("xrootd_port")) if r("xrootd_port") is not None else None)
    if enable_local_htcondor:
        schedd_host = "schedd@fastink-htcondor"
        cm_host = "fastink-htcondor"
    else:
        schedd_host = cli_ui.text_prompt(
            "HTCondor schedd ClassAd Name (condor_status -schedd -af Name, e.g. scheduler@host)",
            str(defaults["schedd_host"]),
            str(r("schedd_host")) if r("schedd_host") else None,
        )
        cm_host = cli_ui.text_prompt("HTCondor collector/CM host", str(defaults["cm_host"]), str(r("cm_host")) if r("cm_host") else None)
    # NOTE: per-jobtype CPU/memory defaults now live on the JobApp classes
    # under fastink.computing.apps.<name>.request_defaults (site overrides
    # go in fastink-dev/overlay/config.ihep.yml jobtype:<name>.htc).  The
    # old global "Default HTCondor job CPUs / memory" prompts were removed
    # because their answers were silently ignored by the render layer.
    krb5_conf_host_path = str(defaults["krb5_conf_host_path"])
    xrootd_krb5_keytab_source_path = ""
    xrootd_krb5_principal = ""
    krb5_validate_service_principal = str(defaults["krb5_validate_service_principal"])
    krb5_validate_realm = str(defaults["krb5_validate_realm"])
    if enable_krb5:
        krb5_conf_host_path = cli_ui.text_prompt(
            "Host krb5.conf path",
            str(defaults["krb5_conf_host_path"]),
            str(r("krb5_conf_host_path")) if r("krb5_conf_host_path") else None,
        )
        if enable_xrootd:
            xrootd_krb5_keytab_source_path = cli_ui.text_prompt(
                "xrootd krb5 keytab source path",
                "",
                str(r("xrootd_krb5_keytab_source_path")) if r("xrootd_krb5_keytab_source_path") else None,
            )
            xrootd_krb5_principal = cli_ui.text_prompt(
                "xrootd krb5 service principal",
                "",
                str(r("xrootd_krb5_principal")) if r("xrootd_krb5_principal") else None,
            )
        # auth.krb5_validate: without these, every Ink-Token check fails (A07).
        krb5_validate_realm = cli_ui.text_prompt(
            "Kerberos token-validation realm (must match the service principal's realm)",
            _principal_realm(xrootd_krb5_principal) or _krb5_conf_default_realm(krb5_conf_host_path),
            str(r("krb5_validate_realm")) if r("krb5_validate_realm") else None,
        )
        krb5_validate_service_principal = cli_ui.text_prompt(
            "Kerberos token-validation service principal (non-krbtgt, same realm; only a TGS/kvno check)",
            xrootd_krb5_principal,
            str(r("krb5_validate_service_principal")) if r("krb5_validate_service_principal") else None,
        )
    slurm_conf_host_path = str(defaults["slurm_conf_host_path"])
    munge_socket_dir = str(defaults["munge_socket_dir"])
    if enable_host_slurm_client:
        slurm_conf_host_path = cli_ui.text_prompt(
            "Host slurm.conf path",
            str(defaults["slurm_conf_host_path"]),
            str(r("slurm_conf_host_path")) if r("slurm_conf_host_path") else None,
        )
        munge_socket_dir = cli_ui.text_prompt(
            "Host munge socket directory",
            str(defaults["munge_socket_dir"]),
            str(r("munge_socket_dir")) if r("munge_socket_dir") else None,
        )
    ink_production = cli_ui.confirm_prompt("Run FastINK in production mode", bool(defaults["ink_production"]), bool(r("ink_production")) if r("ink_production") is not None else None)
    workers = int(defaults["workers"])
    if ink_production:
        workers = cli_ui.int_prompt("Uvicorn workers in production mode", int(defaults["workers"]), int(r("workers")) if r("workers") is not None else None)
    init_database = cli_ui.confirm_prompt("Initialize database on container start", bool(defaults["init_database"]), bool(r("init_database")) if r("init_database") is not None else None)
    security_access = cli_ui.confirm_prompt("Require token authentication (security_access)", bool(defaults["security_access"]), bool(r("security_access")) if r("security_access") is not None else None)

    nginx_cert_source_path = ""
    nginx_key_source_path = ""
    extra_mounts_file_default = str((deploy_dir / "extra-mounts.txt").resolve())
    extra_mounts_file = ""
    if cli_ui.confirm_prompt("Use an extra mount list file", False, bool(r("extra_mounts_file")) if r("extra_mounts_file") else None):
        ensure_default_extra_mounts_file(deploy_dir)
        extra_mounts_file = cli_ui.text_prompt("Extra mount list file path", extra_mounts_file_default, str(r("extra_mounts_file")) if r("extra_mounts_file") else None)
    if enable_nginx and cli_ui.confirm_prompt("Use an existing TLS certificate and key", False, bool(r("nginx_cert_source_path")) if r("nginx_cert_source_path") else None):
        nginx_cert_source_path = cli_ui.text_prompt("TLS certificate path", "", str(r("nginx_cert_source_path")) if r("nginx_cert_source_path") else None)
        nginx_key_source_path = cli_ui.text_prompt("TLS private key path", "", str(r("nginx_key_source_path")) if r("nginx_key_source_path") else None)
    nginx_real_ip_from = ""
    if enable_nginx:
        nginx_real_ip_from = cli_ui.text_prompt(
            "Trusted nginx real-IP source IPs/CIDRs (comma-separated, optional)",
            "", str(r("nginx_real_ip_from")) if r("nginx_real_ip_from") else None,
        )

    cli_ui.step("Runtime credentials")
    db_name = cli_ui.text_prompt("Database name", str(defaults["db_name"]), str(r("db_name")) if r("db_name") else None)
    db_user = cli_ui.text_prompt("Database user", str(defaults["db_user"]), str(r("db_user")) if r("db_user") else None)
    db_root_password = cli_ui.secret_prompt("Database root password", secrets.token_urlsafe(18), str(r("db_root_password")) if r("db_root_password") else None)
    db_password = cli_ui.secret_prompt("Database user password", secrets.token_urlsafe(18), str(r("db_password")) if r("db_password") else None)
    redis_password = cli_ui.secret_prompt("Redis password", secrets.token_urlsafe(18), str(r("redis_password")) if r("redis_password") else None)
    file_share_jwt_secret = cli_ui.secret_prompt(
        "InkFront file-share JWT secret (must match InkFront)",
        secrets.token_hex(32),
        str(r("file_share_jwt_secret")) if r("file_share_jwt_secret") else None,
    )

    skeleton = _build_answer_skeleton(defaults)
    skeleton.update({
        "profile": "custom",
        "image_source": image_source,
        "server_image": server_image,
        "cron_image": cron_image,
        "rootbrowse_image": rootbrowse_image,
        "xrootd_image": xrootd_image,
        "base_image_source": base_image_source,
        "build_flavor": build_flavor,
        "xrootd_trace": xrootd_trace,
        "xrootd_export_stage": xrootd_export_stage,
        "htcondor_image": htcondor_image,
        "db_image": db_image,
        "redis_image": redis_image,
        "nginx_image": nginx_image,
        "project_name": project_name,
        "data_root": data_root,
        "enable_nginx": enable_nginx,
        "enable_xrootd": enable_xrootd,
        "enable_krb5": enable_krb5,
        "enable_local_htcondor": enable_local_htcondor,
        "enable_host_slurm_client": enable_host_slurm_client,
        "enable_accounts_sync": enable_accounts_sync,
        "security_access": security_access,
        "host_name": host_name,
        "admin_username": admin_username,
        "htcondor_internal_domain": htcondor_internal_domain,
        "host_port": host_port,
        "rootbrowse_port": rootbrowse_port,
        "xrootd_port": xrootd_port,
        "schedd_host": schedd_host,
        "cm_host": cm_host,
        "krb5_conf_host_path": krb5_conf_host_path,
        "xrootd_krb5_keytab_source_path": xrootd_krb5_keytab_source_path,
        "xrootd_krb5_principal": xrootd_krb5_principal,
        "krb5_validate_service_principal": krb5_validate_service_principal,
        "krb5_validate_realm": krb5_validate_realm,
        "slurm_conf_host_path": slurm_conf_host_path,
        "munge_socket_dir": munge_socket_dir,
        "workers": workers,
        "ink_production": ink_production,
        "init_database": init_database,
        "db_name": db_name,
        "db_user": db_user,
        "db_root_password": db_root_password,
        "db_password": db_password,
        "redis_password": redis_password,
        "file_share_jwt_secret": file_share_jwt_secret,
        "extra_mounts_file": extra_mounts_file,
        "nginx_cert_source_path": nginx_cert_source_path,
        "nginx_key_source_path": nginx_key_source_path,
        "nginx_real_ip_from": nginx_real_ip_from,
    })
    finalize_mount_answers(skeleton, deploy_dir)
    return normalize_answers(skeleton, profile="custom", deploy_dir=deploy_dir)


# ---------------------------------------------------------------------------
# Private helpers
# ---------------------------------------------------------------------------


def _build_answer_skeleton(defaults: dict[str, object]) -> dict[str, object]:
    """Return a dict of answer keys that share the same default source
    between quickstart and custom profiles.

    Each profile builder then overrides profile-specific and
    user-provided values on top of this skeleton.
    """
    return {
        "server_image": str(defaults["server_image"]),
        "cron_image": str(defaults["cron_image"]),
        "rootbrowse_image": str(defaults["rootbrowse_image"]),
        "xrootd_image": str(defaults["xrootd_image"]),
        "base_image_source": str(defaults["base_image_source"]),
        "build_flavor": str(defaults["build_flavor"]),
        "xrootd_trace": str(defaults["xrootd_trace"]),
        "xrootd_export_stage": bool(defaults["xrootd_export_stage"]),
        "htcondor_image": str(defaults["htcondor_image"]),
        "db_image": str(defaults["db_image"]),
        "redis_image": str(defaults["redis_image"]),
        "nginx_image": str(defaults["nginx_image"]),
        "project_name": str(defaults["project_name"]),
        "data_root": defaults["data_root"],
        "host_name": str(defaults["host_name"]),
        "htcondor_internal_domain": str(defaults["htcondor_internal_domain"]),
        "host_port": int(defaults["host_port"]),
        "rootbrowse_port": int(defaults["rootbrowse_port"]),
        "xrootd_port": int(defaults["xrootd_port"]),
        "krb5_conf_host_path": str(defaults["krb5_conf_host_path"]),
        "xrootd_krb5_keytab_source_path": "",
        "xrootd_krb5_principal": "",
        "krb5_validate_service_principal": str(defaults["krb5_validate_service_principal"]),
        "krb5_validate_realm": str(defaults["krb5_validate_realm"]),
        "slurm_conf_host_path": str(defaults["slurm_conf_host_path"]),
        "munge_socket_dir": str(defaults["munge_socket_dir"]),
        "plugin_pip_packages": str(defaults["plugin_pip_packages"]),
        "plugin_editable_dirs": str(defaults["plugin_editable_dirs"]),
        "server_preload_script_dirs": str(defaults["server_preload_script_dirs"]),
        "server_preload_scripts": str(defaults["server_preload_scripts"]),
        "cron_preload_script_dirs": str(defaults["cron_preload_script_dirs"]),
        "cron_preload_scripts": str(defaults["cron_preload_scripts"]),
        "rootbrowse_preload_script_dirs": str(defaults["rootbrowse_preload_script_dirs"]),
        "rootbrowse_preload_scripts": str(defaults["rootbrowse_preload_scripts"]),
    }
