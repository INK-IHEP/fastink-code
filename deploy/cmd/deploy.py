#!/usr/bin/env python3
import argparse
import shutil
import unicodedata
import ssl
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

from cmd.common import DEPLOY_DIR, DEPLOY_PATHS
from lib import cli_ui
from lib.defaults import build_health_url, default_answers, required_images
from lib.base_image_source import resolve_base_images
from lib.types import get_bool
from lib.deploy_io import ensure_private_dir, write_bundle
from lib.host_runtime import check_host_prerequisites
from lib.render import render_bundle
from lib.questionnaire import (
    apply_overrides,
    build_paths_from_answers,
    build_quickstart_answers,
    collect_answers_custom,
    load_answers_from_file,
    load_saved_answers,
    print_preparation_notes,
    try_load_saved_answers,
)
from lib.types import get_bool, DeployAnswers


REPO_ROOT = DEPLOY_PATHS.repo_root
REUSE_PREVIOUS = "__FASTINK_REUSE_PREVIOUS__"


def run_command(cmd: list[str], cwd: Path = REPO_ROOT) -> None:
    cli_ui.info(f"+ {' '.join(cmd)}")
    subprocess.run(cmd, cwd=cwd, check=True)


def check_prerequisites() -> None:
    # Basic checks: docker, docker compose, mountpoint (always required)
    try:
        check_host_prerequisites(require_cvmfs=False)
    except RuntimeError as exc:
        cli_ui.error(str(exc))
        sys.exit(1)


def check_cvmfs(answers: DeployAnswers) -> None:
    # CVMFS check: warn but don't block deployment. Paths can be
    # customized per deployment via the cvmfs_required_paths answer.
    try:
        check_host_prerequisites(
            require_cvmfs=True,
            cvmfs_paths=answers.get("cvmfs_required_paths") or None,
        )
    except RuntimeError as exc:
        cli_ui.warning(str(exc))
        cli_ui.info("Jobs requiring CVMFS-hosted software (Jupyter, ROOT, VNC) will not work.")
        cli_ui.info("File browsing and non-CVMFS-dependent functionality will still be available.")


def stage_nginx_tls_material(answers: DeployAnswers, paths: dict[str, Path]) -> list[str]:
    notes: list[str] = []
    if not get_bool(answers, "enable_nginx"):
        return notes

    cert_source = str(answers.get("nginx_cert_source_path", "") or "").strip()
    key_source = str(answers.get("nginx_key_source_path", "") or "").strip()
    cert_target = paths.get("nginx_cert_path")
    key_target = paths.get("nginx_key_path")
    if cert_target is None or key_target is None:
        return notes

    cert_target = Path(cert_target)
    key_target = Path(key_target)
    if cert_source or key_source:
        if not cert_source or not key_source:
            raise RuntimeError("Both TLS certificate path and private key path must be provided")
        cert_source_path = Path(cert_source).expanduser().resolve()
        key_source_path = Path(key_source).expanduser().resolve()
        for src, tgt, mode, label in [
            (cert_source_path, cert_target, 0o644, "TLS certificate"),
            (key_source_path, key_target, 0o600, "TLS private key"),
        ]:
            if src == tgt.resolve():
                notes.append(f"{label} already staged at: {tgt}")
            elif not src.exists() and tgt.exists() and tgt.stat().st_size > 0:
                notes.append(f"{label} source unavailable, reusing previously staged: {tgt}")
            elif not src.exists():
                raise FileNotFoundError(f"{label} not found: {src}")
            else:
                shutil.copy2(src, tgt)
                tgt.chmod(mode)
                notes.append(f"Using user-provided {label.lower()} copied into: {tgt}")
    else:
        notes.append(f"No TLS certificate provided. A self-signed certificate will be created at: {cert_target}")
        notes.append(f"The matching private key will be created at: {key_target}")
    return notes


def build_xrootd_notes(paths: dict[str, Path]) -> list[str]:
    sss_keytab = Path(paths["xrootd_sss_keytab_path"]).resolve()
    krb5_keytab = Path(paths["xrootd_krb5_keytab_path"]).resolve()
    return [
        f"xrootd shared-secret keytab: {sss_keytab}",
        f"xrootd krb5 keytab staging path (copied from your source when Kerberos is enabled; this copy is mounted): {krb5_keytab}",
    ]


def validate_krb5_paths(answers: DeployAnswers, paths: dict[str, Path]) -> list[str]:
    notes: list[str] = []
    if not get_bool(answers, "enable_krb5"):
        return notes

    krb5_conf_host_path = Path(str(answers.get("krb5_conf_host_path", "")).strip()).expanduser().resolve()
    if not krb5_conf_host_path.exists():
        raise FileNotFoundError(f"Host krb5.conf not found: {krb5_conf_host_path}")
    notes.append(f"Using host krb5.conf from: {krb5_conf_host_path}")

    if get_bool(answers, "enable_xrootd"):
        keytab_text = str(answers.get("xrootd_krb5_keytab_source_path", "")).strip()
        if not keytab_text:
            raise RuntimeError("Kerberos-enabled xrootd requires an xrootd krb5 keytab source path")
        xrootd_krb5_keytab_source_path = Path(keytab_text).expanduser().resolve()
        if not xrootd_krb5_keytab_source_path.exists():
            raise FileNotFoundError(f"xrootd krb5 keytab not found: {xrootd_krb5_keytab_source_path}")

        # Copy keytab into .deploy/ so we can set permissions without touching
        # the original.  The answer keeps the operator's path: it is the source
        # for the next --reuse (keytab rotation) and the path reported when the
        # file is missing.  The render mounts the staged copy via `paths`.
        keytab_target = paths["xrootd_krb5_keytab_path"]
        keytab_target.parent.mkdir(parents=True, exist_ok=True)
        if xrootd_krb5_keytab_source_path == keytab_target.resolve():
            # A 5.7.0 deploy persisted the staging path as the source; accept
            # it rather than raising SameFileError, but say that rotation no
            # longer reaches the staging copy.
            notes.append(
                "WARNING: xrootd krb5 keytab source is the staged copy itself "
                f"({keytab_target}); a rotated keytab will NOT be copied. Point "
                "xrootd_krb5_keytab_source_path back at the real keytab (5.7.0 "
                "persisted the staging path into answers.json)."
            )
        else:
            shutil.copy2(xrootd_krb5_keytab_source_path, keytab_target)
            notes.append(
                f"xrootd krb5 keytab copied to: {keytab_target} (permissions set to 0600)"
            )
        keytab_target.chmod(0o600)
        if keytab_target.stat().st_size == 0:
            # An empty source, or an answers file whose source points at the
            # placeholder build_runtime_paths() touched after .deploy/xrootd/
            # was wiped.  Mounting it would only break krb5 auth later.
            raise FileNotFoundError(
                "xrootd krb5 keytab is empty: "
                f"{xrootd_krb5_keytab_source_path} (set "
                "xrootd_krb5_keytab_source_path to the real keytab)"
            )
        # Tell the render which copy to mount; `paths` is not persisted, so the
        # answers keep the operator's source and a standalone render falls back
        # to it (the placeholder build_runtime_paths() creates is empty).
        paths["xrootd_krb5_keytab_staged_path"] = keytab_target

        principal = str(answers.get("xrootd_krb5_principal", "")).strip()
        if not principal:
            raise RuntimeError("Kerberos-enabled xrootd requires an xrootd service principal")
        notes.append(f"Using xrootd krb5 principal: {principal}")
    return notes


def validate_krb5_auth_settings(answers: DeployAnswers) -> list[str]:
    """Fail fast when ``auth.krb5_validate`` cannot validate anything.

    The runtime is fail-closed: an empty ``service_principal``/``realm`` makes
    every Ink-Token check return A07, which surfaces as a login loop.  Catch it
    before rendering instead of after the site is "deployed".
    """
    principal = str(answers.get("krb5_validate_service_principal", "")).strip()
    realm = str(answers.get("krb5_validate_realm", "")).strip()

    missing = [
        name
        for name, value in (
            ("krb5_validate_service_principal", principal),
            ("krb5_validate_realm", realm),
        )
        if not value
    ]
    if missing:
        raise RuntimeError(
            "auth.type=krb5 requires "
            + " and ".join(missing)
            + " (empty disables every token validation, A07); set them in "
            "answers.json or with --set, see deploy/README.md"
        )
    # Mirror krb5_validate_runtime._principal/_realm so a value that deploys is
    # the same value the runtime accepts (otherwise the site deploys and then
    # returns A07 on every token).
    for name, value in (
        ("krb5_validate_service_principal", principal),
        ("krb5_validate_realm", realm),
    ):
        if any(unicodedata.category(char) in {"Cc", "Cf"} for char in value):
            raise RuntimeError(f"{name} must not contain control characters")
        try:
            value.encode("utf-8")
        except UnicodeEncodeError:
            raise RuntimeError(f"{name} must be valid UTF-8 text") from None
    if any(char.isspace() for char in principal):
        raise RuntimeError(
            "krb5_validate_service_principal must not contain whitespace"
        )
    if "\\" in principal or principal.count("@") != 1:
        raise RuntimeError(
            "krb5_validate_service_principal must use exactly one '@' separator "
            f"(got {principal!r})"
        )
    service, principal_realm = principal.split("@")
    if not service or not principal_realm:
        raise RuntimeError(
            "krb5_validate_service_principal needs non-empty service and realm "
            f"parts (got {principal!r})"
        )
    components = service.split("/")
    if any(not component for component in components):
        raise RuntimeError(
            "krb5_validate_service_principal must not contain empty components "
            f"(got {principal!r})"
        )
    if any(component.startswith("-") for component in components):
        raise RuntimeError(
            "krb5_validate_service_principal components must not start with '-'"
        )
    if components[0].casefold() == "krbtgt":
        raise RuntimeError(
            "krb5_validate_service_principal must not be a krbtgt principal"
        )
    if (
        realm.startswith("-")
        or any(char in realm for char in "/@\\")
        or any(char.isspace() for char in realm)
    ):
        raise RuntimeError(
            f"krb5_validate_realm must be one unescaped component (got {realm!r})"
        )
    if principal_realm != realm:
        raise RuntimeError(
            f"krb5_validate_service_principal realm {principal_realm!r} does not "
            f"match krb5_validate_realm {realm!r}"
        )
    return [f"Kerberos token validation: principal {principal}, realm {realm}"]


def run_init_container(answers: DeployAnswers, paths: dict[str, Path]) -> None:
    cli_ui.step("Initialize runtime assets")
    cmd = [
        "docker",
        "run",
        "--rm",
        "-e",
        f"FASTINK_ENABLE_NGINX={'true' if answers.get('enable_nginx') else 'false'}",
        "-e",
        f"FASTINK_ENABLE_XROOTD={'true' if answers.get('enable_xrootd') else 'false'}",
        "-e",
        f"FASTINK_ENABLE_LOCAL_HTCONDOR={'true' if answers.get('enable_local_htcondor') else 'false'}",
        "-e",
        f"FASTINK_ENABLE_HOST_SLURM_CLIENT={'true' if answers.get('enable_host_slurm_client') else 'false'}",
        "-e",
        f"FASTINK_HOST_NAME={answers.get('host_name', 'localhost')}",
        "-v",
        f"{paths['etc_init_dir'].resolve()}:/work/etc-init",
        "-v",
        "/etc/passwd:/host-etc/passwd:ro",
        "-v",
        "/etc/group:/host-etc/group:ro",
        "-v",
        "/etc/shadow:/host-etc/shadow:ro",
        "-v",
        "/etc/gshadow:/host-etc/gshadow:ro",
        "-v",
        f"{paths['keys_dir'].resolve()}:/work/keys",
    ]
    if get_bool(answers, "enable_nginx"):
        cmd.extend(["-v", f"{paths['nginx_dir'].resolve()}:/work/nginx"])
    if get_bool(answers, "enable_xrootd"):
        cmd.extend(["-v", f"{paths['xrootd_dir'].resolve()}:/work/xrootd"])
    cmd.append(str(answers["init_image"]))
    run_command(cmd)


def print_post_install_notes(
    answers: DeployAnswers,
    paths: dict[str, Path],
    nginx_notes: list[str],
    xrootd_notes: list[str],
    krb5_notes: list[str],
) -> None:
    cli_ui.step("Post-install notes")

    server_private_key = paths.get("server_ssh_private_key_path")
    server_public_key = paths.get("server_ssh_public_key_path")
    if server_private_key and server_public_key:
        cli_ui.info(f"SSH private key for FastINK server: {server_private_key}")
        cli_ui.info(f"SSH public key to distribute to condor/slurm/login nodes: {server_public_key}")
        cli_ui.info("Install that public key into the remote runtime account's authorized_keys before using remote compute backends.")

    if get_bool(answers, "enable_nginx"):
        for note in nginx_notes:
            cli_ui.info(note)

    if get_bool(answers, "enable_xrootd"):
        for note in xrootd_notes:
            cli_ui.info(note)
    if get_bool(answers, "enable_krb5"):
        for note in krb5_notes:
            cli_ui.info(note)

    cli_ui.info("If you plan to use Slurm backends, install and configure a Slurm client on the host, keep sbatch/sacct/scontrol/scancel available, and expose the host munge socket plus Slurm config to the deployment.")


def wait_for_health(url: str, timeout_seconds: int = 90) -> bool:
    deadline = time.time() + timeout_seconds
    handlers = [urllib.request.ProxyHandler({})]
    if url.startswith("https://"):
        handlers.append(urllib.request.HTTPSHandler(context=ssl._create_unverified_context()))
    opener = urllib.request.build_opener(*handlers)
    with cli_ui.spinner("Waiting for health check") as prog:
        while time.time() < deadline:
            try:
                with opener.open(url, timeout=5) as response:
                    if response.status == 200:
                        return True
            except (urllib.error.URLError, TimeoutError, ConnectionError):
                time.sleep(2)
    return False


def main() -> None:
    # Re-parse args — fastinkctl dispatcher may have stripped the subcommand name
    parser = argparse.ArgumentParser(
        description="Deploy FastINK. Run without arguments for interactive mode.",
        epilog="Run 'fastinkctl status' to see the current deployment state.",
    )
    parser.add_argument("--profile", choices=["quickstart", "custom"])
    parser.add_argument("--answers-file", type=Path, metavar="PATH")
    parser.add_argument("--set", dest="overrides", action="append", default=[], metavar="KEY=VALUE")
    parser.add_argument("--render-only", action="store_true")
    parser.add_argument("--yes", action="store_true")
    parser.add_argument("--reuse", action="store_true")
    args = parser.parse_args()

    cli_ui.ensure_deps(DEPLOY_DIR)
    ensure_private_dir(DEPLOY_DIR)
    cli_ui.banner()
    check_prerequisites()

    # ---- Determine answers ----
    if args.answers_file:
        cli_ui.step("Load answers from file")
        answers = load_answers_from_file(args.answers_file.resolve(), DEPLOY_DIR)
        answers = apply_overrides(answers, args.overrides)
    elif args.reuse:
        cli_ui.step("Reuse existing deployment")
        answers = load_saved_answers(DEPLOY_DIR)
        answers = apply_overrides(answers, args.overrides)
    else:
        print_preparation_notes(DEPLOY_DIR)
        previous_answers = try_load_saved_answers(DEPLOY_DIR)

        if DEPLOY_DIR.exists() and any(
            p for p in DEPLOY_DIR.iterdir() if p.name != ".deps"
        ):
            if not args.yes:
                overwrite = cli_ui.confirm_prompt(f"{DEPLOY_DIR} already exists. Overwrite generated files", True)
                if not overwrite:
                    cli_ui.warning("Aborted.")
                    sys.exit(0)

        profile = args.profile
        if profile is None:
            cli_ui.step("Choose deployment profile")
            profile = cli_ui.choice_prompt(
                "Deployment profile",
                ["quickstart", "custom"],
                "quickstart",
                str(previous_answers["profile"]) if previous_answers and previous_answers.get("profile") else None,
            )

        if profile == "quickstart":
            defaults = default_answers("quickstart", DEPLOY_DIR)
            answers = build_quickstart_answers(defaults, DEPLOY_DIR, previous_answers=previous_answers)
            answers = apply_overrides(answers, args.overrides)
            if not args.yes:
                confirmed = cli_ui.confirm_prompt("Proceed with this configuration", True)
                if not confirmed:
                    cli_ui.warning("Aborted.")
                    sys.exit(0)
        else:
            answers = collect_answers_custom(previous_answers=previous_answers, deploy_dir=DEPLOY_DIR)
            answers = apply_overrides(answers, args.overrides)

    # Post-override enforcement status: one authoritative line for every
    # path (quickstart / custom / --reuse / --answers-file), so an upgrade
    # that silently normalizes security_access to true cannot go unnoticed.
    if get_bool(answers, "security_access"):
        cli_ui.info("Token enforcement (security_access): ON — non-skip API paths require Ink-Username/Ink-Token")
    else:
        cli_ui.warning("Token enforcement (security_access): OFF — all API paths reachable without a token")

    # ---- Render ----
    check_cvmfs(answers)
    paths = build_paths_from_answers(answers, DEPLOY_DIR)

    nginx_notes = stage_nginx_tls_material(answers, paths)
    xrootd_notes = build_xrootd_notes(paths) if get_bool(answers, "enable_xrootd") else []
    krb5_notes = validate_krb5_paths(answers, paths) if get_bool(answers, "enable_krb5") else []
    if get_bool(answers, "enable_krb5"):
        krb5_notes += validate_krb5_auth_settings(answers)

    cli_ui.step("Render deployment files")
    bundle = render_bundle(
        str(answers["profile"]),
        answers,
        paths,
        DEPLOY_DIR,
        initialize_host_assets=False,
    )
    write_bundle(DEPLOY_DIR, bundle, answers)

    if args.render_only:
        cli_ui.success(f"Render complete. Deployment files written to: {DEPLOY_DIR}")
        return

    # ---- Build and deploy ----
    build_or_pull_images(answers)
    run_init_container(answers, paths)
    deploy_stack(answers)

    # ---- Health check ----
    health_url = build_health_url(answers)
    cli_ui.step(f"Wait for health check: {health_url}")
    if wait_for_health(health_url):
        cli_ui.success(f"Deployment completed. Health check passed: {health_url}")
        print_post_install_notes(answers, paths, nginx_notes, xrootd_notes, krb5_notes)
        return

    print_post_install_notes(answers, paths, nginx_notes, xrootd_notes, krb5_notes)
    cli_ui.error(f"Services started, but health check did not pass within timeout: {health_url}")
    sys.exit(1)


def build_or_pull_images(answers: DeployAnswers) -> None:
    cli_ui.step("Prepare images")

    if answers["image_source"] == "build":
        enable_xrootd = get_bool(answers, "enable_xrootd")
        base_images = resolve_base_images(answers)
        build_flavor = str(answers.get("build_flavor", "public")).strip().lower()
        if build_flavor not in {"public", "ihep"}:
            raise ValueError(f"Unsupported build_flavor: {build_flavor}")
        if base_images:
            cli_ui.info("Build base images: " + ", ".join(f"{k}={v}" for k, v in base_images.items()))
        cli_ui.info(f"Build flavor: {build_flavor}")
        if build_flavor == "public" and any(
            value.startswith("dockerhub.ihep.ac.cn/") for value in base_images.values()
        ):
            cli_ui.warning(
                "IHEP base images with build_flavor=public: AFS/Slurm site packages "
                "are not installed. Set build_flavor=ihep if this site needs them."
            )
        images_to_build = [
            ("init", answers["init_image"]),
            ("server", answers["server_image"]),
            ("cron", answers["cron_image"]),
            ("rootbrowse", answers["rootbrowse_image"]),
        ]
        if enable_xrootd:
            images_to_build.append(("xrootd", answers["xrootd_image"]))
        if get_bool(answers, "enable_local_htcondor"):
            images_to_build.append(("htcondor", answers["htcondor_image"]))

        total = len(images_to_build)
        # Third-party images are never built; pre-pull them in build mode
        # too so the progress bar covers everything compose will start and
        # no implicit pull happens at `up` time.
        third_party = [
            ("db", str(answers["db_image"])),
            ("redis", str(answers["redis_image"])),
        ]
        if get_bool(answers, "enable_nginx"):
            third_party.append(("nginx", str(answers["nginx_image"])))
        total += len(third_party)

        p, tid = cli_ui.progress_bar("Building images", total=total)
        try:
            for name, tag in images_to_build:
                p.advance(tid) if tid is not None else None
                cmd = ["docker", "build", "-f", f"deploy/images/{name}/Dockerfile", "-t", str(tag)]
                if name == "cron":
                    cmd.extend(["--build-arg", f"BASE_IMAGE={answers['server_image']}"])
                elif name in base_images:
                    cmd.extend(["--build-arg", f"BASE_IMAGE={base_images[name]}"])
                if name in {"server", "rootbrowse"}:
                    cmd.extend(["--build-arg", f"BUILD_FLAVOR={build_flavor}"])
                cmd.append(".")
                run_command(cmd)
            for _, image in third_party:
                p.advance(tid) if tid is not None else None
                run_command(["docker", "pull", image])
        finally:
            p.stop()
        return

    p, tid = cli_ui.progress_bar("Pulling images", total=len(list(required_images(answers))))
    try:
        for _, image in required_images(answers):
            p.advance(tid) if tid is not None else None
            run_command(["docker", "pull", image])
    finally:
        p.stop()


def deploy_stack(answers: DeployAnswers) -> None:
    cli_ui.step("Start services with docker compose")
    from lib.compose import compose_up

    project_name = str(answers["project_name"])
    compose_file = (DEPLOY_DIR / "docker-compose.yml").resolve()
    cli_ui.info(f"+ docker compose -p {project_name} -f {compose_file} up -d")
    rc = compose_up(project_name, compose_file)
    if rc != 0:
        cli_ui.error(f"docker compose up failed with exit code {rc}")
        sys.exit(1)


if __name__ == "__main__":
    main()
