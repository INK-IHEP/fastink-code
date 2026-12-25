import signal
import asyncio, json
import grp
import pwd, os, re, base64
from pathlib import Path
from shlex import quote, split
from typing import Optional
from datetime import datetime
from zoneinfo import ZoneInfo
from pathlib import Path, PurePath
from fastink.storage import common
from fastink.auth.backends.krb5 import get_krb5
from fastapi import HTTPException
from fastink.common.logger import logger
from fastink.common.config import get_config
from fastink.common.hooks import hookable
from fastink.computing.tools.db.db_tools import *
from fastink.computing.tools.gateway.gateway_utils import *
from fastink.computing.htc.htc_check_job import *


def parse_info(info, key):
    try:
        json_data = json.loads(info)
        if key in json_data:
            return json_data[key]
    except json.JSONDecodeError:
        lines = info.split('\n')
        for line in lines:
            if line.strip().startswith(f'"{key}"'):
                return line.split(':')[1].strip().strip('" ,')
    except Exception as e:
        logger.error("Error parsing %s: %s", key, e)
    return None


def replace_job_id(file_path, job_id):
    # 如果字符串中包含 %j，则替换为 job_id
    if '%j' in file_path:
        file_path = file_path.replace('%j', str(job_id))
    return file_path
    

def change_uid_to_username(uid: int):
    try:
        return pwd.getpwuid(uid).pw_name
    except KeyError:
        raise ValueError(f"No USERNAME found for UID: '{uid}'")
    

def change_username_to_uid(username: str):
    try:
        return pwd.getpwnam(username).pw_uid
    except KeyError:
        raise ValueError(f"No UID found for username '{username}'")

    
async def read_file(uid, file_path: str) -> str:

    file_content = ""
    username = change_uid_to_username(uid)
    krb5_enabled = get_config("common", "krb5_enabled")
    xrootd_path = get_config("storage", "xrd_host")
    file_content = await common.cat_file(fname=file_path, username=username, mgm=xrootd_path, krb5_enabled=krb5_enabled)

    return file_content


def safe_get(arr, idx, default=""):
    return arr[idx] if idx < len(arr) else default


def safe_int(s: str, default: Optional[int] = None) -> Optional[int]:
    try:
        s = (s or "").strip()
        if s == "" or s.lower() in {"undefined", "null", "none"}:
            return default
        return int(s)
    except Exception:
        return default
    

def ts_to_str(ts: Optional[int]) -> str:
    if not ts or ts <= 0:
        return ""
    return datetime.fromtimestamp(ts, ZoneInfo("Asia/Shanghai")).strftime("%Y-%m-%d %H:%M:%S")

def jobid_sort_key(x: dict) -> int:
    jid = str(x.get("jobId") or "").strip()
    if not jid:
        return 10**18
    try:
        return int(jid)
    except ValueError:
        try:
            return int(jid.split(".")[0])
        except Exception:
            return 0

def clean_query_value(v: object) -> str:
    _BAD_LOWER = {"undefined", "null", "none", "unknown", "n/a", "na", "nil"}
    if v is None:
        return ""
    if isinstance(v, (bytes, bytearray)):
        v = v.decode("utf-8", errors="ignore")
    
    s = str(v).strip()
    
    if len(s) >= 2 and ((s[0] == s[-1] == '"') or (s[0] == s[-1] == "'")):
        s = s[1:-1].strip()
    
    if s.lower() in _BAD_LOWER:
        return ""
    
    return " ".join(s.split())


def jobid_sort_key(x: dict) -> int:
    jid = (x.get("jobId") or "").strip()
    if not jid:
        return 10**18
    try:
        return int(jid)
    except ValueError:
        try:
            return int(jid.split(".")[0])
        except Exception:
            return 0


def build_requirements(request_wn=None, request_arch=None) -> str:
    conds = []
    if request_wn:
        safe_wn = str(request_wn).replace('"', r'\"')
        conds.append(f'(TARGET.Machine == "{safe_wn}")')

    if request_arch:
        arch_in = "aarch64" if request_arch is True else str(request_arch).lower()
        if arch_in in ("aarch64", "arm64", "arm"):
            arch_val = "AARCH64"
        elif arch_in in ("x86_64", "amd64", "x64", "x86"):
            arch_val = "X86_64"
        else:
            arch_val = arch_in.upper()
        conds.append(f'(TARGET.Arch == "{arch_val}")')

    return "True" if not conds else " && ".join(conds)

async def create_iptables(uid, jobid, job_iptables_status, job_iptables_clean, clusterid):

    if job_iptables_clean == 0 and job_iptables_status == 0:        
        job_path, = get_job_path(uid, jobid, clusterid)
        info_file = f"{job_path}/ssh_login.info"  

        try:
            login_info = await read_file(uid, info_file)
            worker_host = parse_info(login_info, "HOST")
            worker_port = parse_info(login_info, "PORT")

        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

        login_port = build_gateway_iptable(worker_host, worker_port, str(uid))

        update_iptable_status(uid, jobid, login_port, clusterid)  


def delete_iptables(uid, jobId, gateway_port, clusterid):
    
    delete_gateway_iptable(gateway_port)
    update_iptable_status(uid, jobId, 0, clusterid)
    update_iptable_clean(uid, jobId, 1, clusterid)



def get_user_exp_group(uid):
    # 查询用户信息 → 主组 GID
    gid = pwd.getpwuid(uid).pw_gid

    # 查询组信息 → 组名
    group_name = grp.getgrgid(gid).gr_name
    return map_group_to_experiment(group_name), group_name


@hookable
def map_group_to_experiment(group_name: str) -> Optional[str]:
    """Map a Linux group name to an experiment/collaboration name.

    Default implementation performs no mapping (returns None), so
    callers fall back to the raw group name. Site plugins (e.g., IHEP)
    override this via
    register_hook("fastink.computing.tools.common.utils.map_group_to_experiment")
    with their site's experiment group table.
    """
    return None


@hookable
def get_extra_job_config(username: str, groupname: str, job_type: str, request_os: Optional[str] = None) -> dict:
    """Extra scheduler directives added to generated HTCondor submit files
    when the jobtype config sets extra_param.

    Default implementation only sets a per-user/jobtype concurrency
    limit. Site plugins (e.g., IHEP) override this via
    register_hook("fastink.computing.tools.common.utils.get_extra_job_config")
    to add site accounting ClassAds.
    """
    return {"concurrency_limits": f"inkjob_{username}_{job_type}"}


def get_all_user_groups(username: str, uid: int) -> list[str]:
    primary_gid = pwd.getpwuid(uid).pw_gid
    group_ids = os.getgrouplist(username, primary_gid)
    groups = []
    for gid in group_ids:
        try:
            groups.append(grp.getgrgid(gid).gr_name)
        except KeyError:
            continue
    deduped = []
    for group_name in groups:
        if group_name not in deduped:
            deduped.append(group_name)
    return deduped


def resolve_user_experiments(username: str, uid: int) -> tuple[list[str], list[str]]:
    groups = get_all_user_groups(username, uid)
    experiments = []
    for group_name in groups:
        experiment = map_group_to_experiment(group_name)
        if experiment and experiment not in experiments:
            experiments.append(experiment)
    return groups, experiments


def require_submit_permission(app, username: str) -> None:
    """Refuse a job type the user has no FastINK permission for.

    ``JobApp.submit_permission`` names the permission; the UI tile filter is
    not a security boundary (the API can be called directly), so submission is
    checked here for every path that builds a job.
    """
    required = getattr(app, "submit_permission", None) if app else None
    if not required:
        return
    from fastink.auth.permission import check_user_permission

    try:
        granted = check_user_permission(username, required)
    except Exception as exc:  # noqa: BLE001 -- missing permission row / lookup trouble
        # A deployment that never created the permission must not hand out the
        # app, and must not turn every submission into a 500 either.
        logger.warning(
            f"submit permission {required!r} could not be evaluated for {username}: {exc}"
        )
        granted = False
    if not granted:
        # PermissionError: v3 maps it to 403 and the v2 routers answer with
        # InkStatus.PERMMISSION_DENIED instead of a server error.
        raise PermissionError(
            f"permission '{required}' is required to start a {getattr(app, 'name', 'this')} job"
        )


async def require_submit_permission_async(app, username: str) -> None:
    """Async wrapper: the permission lookup is two blocking DB round-trips.

    Called from the async submit paths so the event loop is not stalled for
    every gated submission (same treatment v3 already gives this call).
    """
    required = getattr(app, "submit_permission", None) if app else None
    if not required:
        return
    from starlette.concurrency import run_in_threadpool

    required_app = app
    try:
        await run_in_threadpool(require_submit_permission, required_app, username)
    except PermissionError:
        raise
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            f"submit permission {required!r} could not be evaluated for {username}: {exc}"
        )
        raise PermissionError(
            f"permission '{required}' is required to start a {getattr(app, 'name', 'this')} job"
        ) from exc


def get_user_exp_group_dir(uid: int) -> str:
    experiment_group, raw_group = get_user_exp_group(uid)
    group_dir = (experiment_group or raw_group or "").lower()
    if not group_dir:
        raise ValueError(f"Failed to resolve experiment group for uid={uid}")
    return group_dir


def get_user_ink_dir(username: str, uid: Optional[int] = None) -> str:
    """Resolve the configured per-user FastINK root directory."""
    template = get_config("computing", "ink_dir", fallback="~") or "~"
    if template == "~":
        return os.path.expanduser(f"~{username}")

    values = {"username": username}
    if any(
        placeholder in template
        for placeholder in (
            "{user_group",
            "{experiment_group",
            "{experiment_group_lower",
        )
    ):
        resolved_uid = uid if uid is not None else change_username_to_uid(username)
        experiment_group, raw_group = get_user_exp_group(resolved_uid)
        experiment_group = experiment_group or raw_group
        values.update(
            user_group=raw_group,
            experiment_group=experiment_group,
            experiment_group_lower=(experiment_group or "").lower(),
        )

    return template.format(**values)


def get_user_jobs_dir(username: str, uid: Optional[int] = None,
                      cluster_id: Optional[str] = None) -> str:
    """Return the FastINK job-directory root for a user.

    Without ``cluster_id`` returns the shared parent ``<ink_dir>/.ink/Jobs``.
    With a ``cluster_id`` returns the per-cluster subdirectory
    ``<ink_dir>/.ink/Jobs/<cluster_id>`` so htcondor and slurm jobs are
    stored side-by-side but never intermixed.

    New jobs go under the cluster-scoped path.  Historical jobs (created
    before the layout change) keep the paths recorded in the DB and will
    continue to be read/managed via those stored paths -- this helper is
    only consulted when a caller needs to CONSTRUCT a fresh job dir.

    ``cluster_id`` is validated against a strict pattern before being
    joined into the filesystem path to prevent traversal attacks if the
    value ever originates from a place we don't fully trust (a stale
    redis payload, a plugin adapter, etc.).
    """
    base = f"{get_user_ink_dir(username, uid)}/.ink/Jobs"
    if cluster_id:
        if not re.fullmatch(r"[A-Za-z0-9_.-]+", cluster_id) or cluster_id in (".", "..") or cluster_id.startswith("."):
            raise ValueError(f"Invalid cluster_id for path: {cluster_id!r}")
        return f"{base}/{cluster_id}"
    return base


async def init_job_dir(username: str, job_type: str, cluster_id: Optional[str] = None):

    XROOTD_PATH = get_config("storage", "xrd_host")
    time_stamp = datetime.now().strftime('%Y%m%d-%H%M%S')
    uid = change_username_to_uid(username)
    job_dir = f"{get_user_jobs_dir(username, uid, cluster_id)}/{job_type}-{time_stamp}"

    logger.debug(f"User job_dir: {job_dir}")
    is_exist, _ = await common.path_exist(name=job_dir, username=username, mgm=XROOTD_PATH)
    if not is_exist:
        # mkdir -p (xrootd behaviour) creates the intermediate
        # ``.ink/Jobs/<cluster_id>`` and the leaf job dir in one call;
        # both inherit mode=700, matching the existing ``.ink/Jobs``
        # permission model.
        await common.mkdir(dname=job_dir, username=username, mode="700", exist_ok=False, mgm=XROOTD_PATH)
    logger.debug(f"Completed the jobdir({job_dir}) init for User({username})")

    KRB5_ENABLED = get_config("common", "krb5_enabled")
    if KRB5_ENABLED:
        token = get_krb5(username)
        if token != "":  
            krb5_decoded_bytes = base64.b64decode(token)
            await common.upload_file(src_data=krb5_decoded_bytes, dst=f"{job_dir}/krb5cc_{uid}", username=username, mgm=XROOTD_PATH, mode="600")
            logger.debug(f"Generate user:{username} KRB5 token successfully.")
        else:
            raise Exception("Generate user KRB5 token failed.")

    return job_dir


#: Keys under ``jobtype.<name>.htc`` that are NOT condor submit-file attributes.
#: They are consumed elsewhere and must be filtered out before the submit file
#: is rendered, otherwise condor_submit prints a
#: ``WARNING: the line '<key> = <v>' was unused ... Is it a typo?`` on every
#: submit:
#:   - init_hours / max_hours / idle_kill_sec / idle_timeout_sec -> INK_* env vars, injected by
#:     generate_submit_command (watchdog knobs, not scheduler attributes);
#:   - arch / workernode -> folded into the requirements expression by
#:     build_requirements();
#:   - schedd_host / cm_host / extra_param / os / RequestCpus / RequestMemory /
#:     walltime -> read explicitly above.
HTC_NON_SUBMIT_KEYS = frozenset({
    "schedd_host", "cm_host", "RequestCpus", "RequestMemory", "walltime",
    "workernode", "extra_param", "os", "arch",
    "init_hours", "max_hours", "idle_kill_sec", "idle_timeout_sec",
})


def _htc_submit_attrs(default_job_config: dict) -> dict:
    """The subset of a merged htc config that becomes condor submit-file lines.

    Shared by ``generate_condor_submit`` and ``generate_condor_sync_submit`` so
    the two render paths cannot drift apart -- they once did, which is how the
    watchdog knobs kept leaking into the sync path's submit file.
    """
    return {
        key: value
        for key, value in default_job_config.items()
        if key not in HTC_NON_SUBMIT_KEYS
    }


async def upload_app_extra_files(app, jobdir, username, mgm):
    """Upload ``JobApp.extra_files`` next to run.sh, preserving relative paths.

    xrdcp does not create parent directories, so nested package layouts
    (e.g. ``apps/webssh/protocol.py``) need an explicit mkdir first.
    No-op for apps without extra files.
    """
    if app is None:
        return
    # JobApp 之外的 duck-typed app（既有测试替身、第三方插件）可能没有这个属性，
    # 按"没有额外文件"处理，不能因缺属性而炸掉提交。
    for rel in getattr(app, "extra_files", None) or []:
        src = app.app_dir() / rel
        dst = f"{jobdir}/{rel}"
        parent = dst.rsplit("/", 1)[0]
        if parent != jobdir:
            await common.mkdir(parent, username=username, mgm=mgm)
        with open(src, "rb") as file:
            content = file.read()
        await common.upload_file(
            src_data=content, dst=dst, username=username, mgm=mgm, mode="700"
        )


async def generate_condor_submit(
    username: str,
    cpu: int,
    mem: int,
    jobtype: str,
    jobdir: str,
    request_os: Optional[str] = None,
    request_wn: Optional[str] = None,
    request_arch: Optional[str] = None,
    arguments: Optional[str] = None
):

    from fastink.computing.apps import registry as _computing_registry
    app = _computing_registry.try_get(jobtype)
    # Permission gate first: a denied submission must not create a job dir or
    # upload anything.
    await require_submit_permission_async(app, username)
    # Merge registry defaults (owned by fastink.computing.apps.<name>) with
    # site config overrides (jobtype:<name>:htc in config.yml, populated
    # by fastink-dev overlays).  Config wins for overlapping keys.
    registry_defaults = dict((app.request_defaults or {}).get("htc", {})) if app else {}
    override = get_config("jobtype", jobtype, fallback={}).get("htc") or {}
    default_job_config = {**registry_defaults, **override}

    extra_param = default_job_config.get("extra_param", True)
    job_cpus = default_job_config.get("RequestCpus", cpu)
    job_mem = default_job_config.get("RequestMemory", mem)
    XROOTD_PATH = get_config("storage", "xrd_host")
    uid = change_username_to_uid(username)

    workernode = default_job_config.get("workernode", request_wn)
    arch = default_job_config.get("arch", request_arch)

    executable_dir = get_config("computing", "cluster_scripts")
    # Shared shell.sh lives at <cluster_scripts>/apps/shell.sh (framework
    # asset colocated with the JobApp abstraction it drives); the per-app
    # run.sh is shipped next to its JobApp class, which also works for
    # plugin-provided apps.
    executable = f"{executable_dir}/apps/shell.sh"

    with open(executable, "rb") as file:
        submitfile_content = file.read()
    await common.upload_file(src_data=submitfile_content, dst=f"{jobdir}/shell.sh", username=username, mgm=XROOTD_PATH, mode="700")

    job_script = str(app.run_script_path()) if app else f"{executable_dir}/apps/{jobtype}/run.sh"
    with open(job_script, "rb") as file:
        job_script_content = file.read()
    await common.upload_file(src_data=job_script_content, dst=f"{jobdir}/run.sh", username=username, mgm=XROOTD_PATH, mode="700")
    await upload_app_extra_files(app, jobdir, username, XROOTD_PATH)

    if app:
        # App-specific submit-time work (e.g. openclaw stages its bind
        # metadata and rewrites arguments). Default is a no-op passthrough.
        prepare_kwargs = dict(
            username=username, uid=uid, job_dir=jobdir, arguments=arguments,
        )
        # 不给第三方 JobApp 增加必需参数；inkterm 用集群上下文做准确的单例检查。
        if getattr(app, "name", None) == "inkterm":
            prepare_kwargs["cluster_id"] = "htcondor"
        arguments = await app.prepare_submit(**prepare_kwargs)
    
    config = {
        "universe": "vanilla",
        "executable": "shell.sh",
        "arguments": arguments,
        "output": f"{jobdir}/$(ClusterId).out",
        "error": f"{jobdir}/$(ClusterId).err",
        "request_cpus": job_cpus,
        "request_memory": job_mem,
        "getenv": "True",
    }    

    config.update(_htc_submit_attrs(default_job_config))

    if extra_param:
        groupname = grp.getgrgid(pwd.getpwuid(uid).pw_gid).gr_name
        extra_job_config = get_extra_job_config(username, groupname, jobtype, request_os)
        for key, value in extra_job_config.items():
            logger.info(f"key: {key}, value: {value}")
            config[f"{key}"] = value

    requirement_expr = build_requirements(workernode, arch)
    config[f"requirements"] = requirement_expr
    config["+FastINK_JobType"] = json.dumps(jobtype)

    lines = [f"{k} = {v}" for k, v in config.items()]
    lines.append("queue")
    submitfile_bytes = ("\n".join(lines) + "\n").encode("utf-8")
    submitfile_name = f"{username}_{jobtype}.sub"

    await common.upload_file(src_data=submitfile_bytes, dst=f"{jobdir}/{submitfile_name}", username=username, mgm=XROOTD_PATH, mode="600")
    logger.debug(f"Completed the submit file initial and upload.")

    return submitfile_name

def generate_submit_command(username: str, job_dir: str, job_type: str, submitfile: str) -> str:
        
    krb5_enabled = get_config("common", "krb5_enabled")
    if isinstance(krb5_enabled, str):
        krb5_enabled = krb5_enabled.strip().lower() in {"1", "true", "yes", "on"}

    uid = change_username_to_uid(username)
    user_shell = pwd.getpwuid(uid).pw_shell
    bash_like = user_shell in {"/bin/bash", "/bin/sh", "/bin/zsh"}
    from fastink.computing.apps import registry as _computing_registry
    noenv_jobtype_list = _computing_registry.noenv_jobtypes()
    special_job = job_type in noenv_jobtype_list

    if special_job:
        if bash_like:
            if user_shell == "/bin/zsh":
                su_prefix = f"su -s /bin/zsh {quote(username)} -c "
            else:
                su_prefix = f"su -s /bin/bash {quote(username)} -c "
        else:
            su_prefix = f"su -s /bin/tcsh {quote(username)} -c "
    else:
        su_prefix = f"su - {quote(username)} -c "

    def env_kv(k: str, v: str) -> str:
        if bash_like:
            return f"export {k}={v}"
        else:
            return f"setenv {k} {v}"

    env_parts = [
        f"cd {quote(job_dir)}",
        env_kv("PATH", "/usr/bin:$PATH"),
        env_kv("LD_LIBRARY_PATH", "/lib64:$LD_LIBRARY_PATH"),
    ]

    if not special_job:
        env_parts.append(env_kv("INKPATH", "$PATH"))
        env_parts.append(env_kv("INKLDPATH", "$LD_LIBRARY_PATH"))

    from fastink.computing.job_lifetime import (
        INACTIVE_GRACE_CHECKS, RESERVED_ENV, resolve_watchdog_settings,
    )
    knobs = resolve_watchdog_settings(job_type)
    env_parts.append(env_kv("INK_INIT_HOURS", knobs["init_hours"]))
    env_parts.append(env_kv("INK_MAX_HOURS", knobs["max_hours"]))
    env_parts.append(env_kv("INK_CHECK_INTERVAL", knobs["check_interval"]))
    env_parts.append(env_kv("INK_ACTIVE_IDLE_SEC", knobs["active_idle"]))
    # Explicit zero prevents an inherited value from switching a sibling app.
    env_parts.append(env_kv("INK_IDLE_TIMEOUT_SEC", knobs["idle_timeout_sec"]))
    # OpenChamber uses this value to select the old or new watchdog policy.
    # Pin it even when zero so the submitter's login environment cannot select it.
    if knobs["idle_kill_sec"] or job_type == "openchamber":
        env_parts.append(env_kv("INK_IDLE_KILL_SEC", knobs["idle_kill_sec"]))
    # Pin the grace period against values inherited from the submitter's shell.
    env_parts.append(env_kv("INK_INACTIVE_GRACE", INACTIVE_GRACE_CHECKS))

    app_section = get_config("jobtype", job_type, fallback={}) or {}

    # Job-side storage tiering (see docs/openchamber-data-tiering.md): hand
    # openchamber jobs the rendered per-user scratch root (chats/tool-output
    # split), since jobtype env values cannot carry per-user templates.
    # Rendered values go FIRST so an explicit jobtype.<name>.env entry below
    # still wins. Any failure must not break submission — the job side treats
    # an unset variable as "feature off".
    if job_type == "openchamber":
        try:
            from fastink.service.code_datadir import render_storage_env
            for env_name, env_value in render_storage_env(username).items():
                env_parts.append(env_kv(env_name, quote(env_value)))
        except Exception as e:
            logger.warning(f"render_storage_env failed for {username} ({job_type}): {e}")

    # Per-app environment overrides: jobtype.<name>.env.{VAR: value}.
    # Exported before condor_submit, so the job inherits them via
    # getenv=True. Sites use this to pin app binaries per environment
    # (e.g. openchamber-web-pre on test, openchamber-web-latest on
    # production) without hardcoding paths in run.sh.
    for env_name, env_value in (app_section.get("env") or {}).items():
        if env_value is None:
            continue
        if str(env_name) in RESERVED_ENV:
            logger.warning(
                f"jobtype.{job_type}.env.{env_name} ignored: watchdog knobs come "
                f"from jobtype.{job_type}.htc / job_time"
            )
            continue
        env_parts.append(env_kv(str(env_name), quote(str(env_value))))


    if krb5_enabled:
        env_parts.insert(1, env_kv("KRB5CCNAME", quote(f"{job_dir}/krb5cc_{uid}")))


    SCHEDD_HOST = get_config("computing", "schedd_host")
    CM_HOST = get_config("computing", "cm_host")

    submit_part = (
        "condor_submit "
        f"-name {quote(SCHEDD_HOST)} "
        f"-pool {quote(CM_HOST)} "
        f"{quote(submitfile)}"
    )

    command = su_prefix + '"' + " && ".join(env_parts + [submit_part]) + '"'
    logger.debug(f"User {username} submit command: {command}")

    return command


def get_parent_dir(path_str: str) -> str:
    parent = str(Path(path_str).parent)
    return "" if parent == "." else parent


async def init_sync_job_dir(username: str, job_type: str, job_dir: Optional[str] = None, script_path: Optional[str] = None, cluster_id: Optional[str] = None) -> str:

    XROOTD_PATH = get_config("storage", "xrd_host")
    uid = change_username_to_uid(username)

    def build_default_job_dir() -> str:
        time_stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
        return f"{get_user_jobs_dir(username, uid, cluster_id)}/{job_type}-{time_stamp}"

    if script_path:
        script_dir = get_parent_dir(script_path)
        final_job_dir = script_dir if script_dir else build_default_job_dir()
    elif job_dir:
        final_job_dir = job_dir
    else: 
        final_job_dir = build_default_job_dir()

    logger.debug(f"User job_dir: {final_job_dir}")

    is_exist, _ = await common.path_exist(name=final_job_dir, username=username, mgm=XROOTD_PATH)
    if not is_exist:
        await common.mkdir(dname=final_job_dir, username=username, mode="700", exist_ok=False, mgm=XROOTD_PATH)
    logger.debug(f"Completed the jobdir({final_job_dir}) init for User({username})")

    if get_config("common", "krb5_enabled"):
        token = get_krb5(username)
        if not token:
            raise Exception("Generate user KRB5 token failed.")

        krb5_decoded_bytes = base64.b64decode(token)
        await common.upload_file(src_data=krb5_decoded_bytes, dst=f"{final_job_dir}/krb5cc_{uid}", username=username, mgm=XROOTD_PATH, mode="600")
        logger.debug(f"Generate user:{username} KRB5 token successfully.")

    return final_job_dir


async def generate_condor_sync_submit(
    username: str,
    cpu: int, 
    mem: int, 
    job_dir: str,
    job_type: str,
    job_script: Optional[str] = None,
    script_path: Optional[str] = None,
    request_os: Optional[str] = None, 
    request_wn: Optional[str] = None, 
    request_arch: Optional[str] = None, 
    arguments: Optional[str] = None
):

    # Permission gate first, before any branch: the script/script_path branches
    # never touch the registry, so a guard inside `else` would be bypassable
    # with `job_type=<app> submit_mode=sync job_script=...`.
    from fastink.computing.apps import registry as _computing_registry
    await require_submit_permission_async(_computing_registry.try_get(job_type), username)

    XROOTD_PATH = get_config("storage", "xrd_host")
    uid = change_username_to_uid(username)
    groupname = grp.getgrgid(pwd.getpwuid(uid).pw_gid).gr_name

    if script_path:
        extra_param = True
        workernode = request_wn
        arch = request_arch
        config = {
            "universe": "vanilla",
            "executable": script_path,
            "arguments": arguments,
            "output": f"{job_dir}/$(ClusterId).out",
            "error": f"{job_dir}/$(ClusterId).err",
            "request_cpus": cpu,
            "request_memory": mem,
            "getenv": "True",
        }
    elif job_script:
        extra_param = True
        workernode = request_wn
        arch = request_arch
        submitfile_content = job_script.encode("utf-8")
        config = {
            "universe": "vanilla",
            "executable": f"{job_dir}/job.sh",
            "arguments": arguments,
            "output": f"{job_dir}/$(ClusterId).out",
            "error": f"{job_dir}/$(ClusterId).err",
            "request_cpus": cpu,
            "request_memory": mem,
            "getenv": "True",
        }
        await common.upload_file(src_data=submitfile_content, dst=f"{job_dir}/job.sh", username=username, mgm=XROOTD_PATH, mode="700")
    else:
        # Merge registry defaults with jobtype: overrides from config.yml.
        from fastink.computing.apps import registry as _computing_registry
        app = _computing_registry.try_get(job_type)
        registry_defaults = dict((app.request_defaults or {}).get("htc", {})) if app else {}
        override = get_config("jobtype", job_type, fallback={}).get("htc") or {}
        default_job_config = {**registry_defaults, **override}
        # 与 generate_condor_submit 一致：没有 app/config defaults 时仍使用请求值。
        # 否则 job_cpus/job_mem 等变量未定义，sync 提交会在渲染 submit file 时崩溃。
        extra_param = default_job_config.get("extra_param", True)
        job_cpus = default_job_config.get("RequestCpus", cpu)
        job_mem = default_job_config.get("RequestMemory", mem)
        workernode = default_job_config.get("workernode", request_wn)
        arch = default_job_config.get("arch", request_arch)

        executable_dir = get_config("computing", "cluster_scripts")
        executable = f"{executable_dir}/apps/shell.sh"

        with open(executable, "rb") as file:
            submitfile_content = file.read()
        await common.upload_file(src_data=submitfile_content, dst=f"{job_dir}/shell.sh", username=username, mgm=XROOTD_PATH, mode="700")

        job_script = str(app.run_script_path()) if app else f"{executable_dir}/apps/{job_type}/run.sh"
        with open(job_script, "rb") as file:
            job_script_content = file.read()
        await common.upload_file(src_data=job_script_content, dst=f"{job_dir}/run.sh", username=username, mgm=XROOTD_PATH, mode="700")
        await upload_app_extra_files(app, job_dir, username, XROOTD_PATH)

        if app:
            prepare_kwargs = dict(
                username=username, uid=uid, job_dir=job_dir, arguments=arguments,
            )
            if getattr(app, "name", None) == "inkterm":
                prepare_kwargs["cluster_id"] = "htcondor"
            arguments = await app.prepare_submit(**prepare_kwargs)
        
        config = {
            "universe": "vanilla",
            "executable": "shell.sh",
            "arguments": arguments,
            "output": f"{job_dir}/$(ClusterId).out",
            "error": f"{job_dir}/$(ClusterId).err",
            "request_cpus": job_cpus,
            "request_memory": job_mem,
            "getenv": "True",
        }    

        config.update(_htc_submit_attrs(default_job_config))

    if extra_param:
        extra_job_config = get_extra_job_config(username, groupname, job_type, request_os)
        for key, value in extra_job_config.items():
            logger.info(f"key: {key}, value: {value}")
            config[f"{key}"] = value

    requirement_expr = build_requirements(workernode, arch)
    config[f"requirements"] = requirement_expr
    config["+FastINK_JobType"] = json.dumps(job_type)

    lines = [f"{k} = {v}" for k, v in config.items()]
    lines.append("queue")
    submitfile_bytes = ("\n".join(lines) + "\n").encode("utf-8")
    submitfile_name = f"{username}_{job_type}.sub"

    await common.upload_file(src_data=submitfile_bytes, dst=f"{job_dir}/{submitfile_name}", username=username, mgm=XROOTD_PATH, mode="600")
    logger.debug(f"Completed the submit file initial and upload.")

    return submitfile_name


def _proc_children(pid):
    children = []
    for tid in os.listdir(f'/proc/{pid}/task'):
        try:
            with open(f'/proc/{pid}/task/{tid}/children') as f:
                children.extend(int(child) for child in f.read().split())
        except OSError:
            continue
    return children


def _descendant_pgids(root_pid):
    """Return process-group ids for root_pid and its descendants only."""
    result = set()
    stack = [root_pid]
    seen = set()
    while stack:
        pid = stack.pop()
        if pid in seen:
            continue
        seen.add(pid)
        try:
            result.add(os.getpgid(pid))
            stack.extend(_proc_children(pid))
        except OSError:
            continue
    return result


async def _track_process_groups(root_pid, groups, stop):
    # su may create its own session/process group, distinct from the shell's.
    # Keep sampling descendants while the command runs so fast commands cannot
    # exit before we know the group of any profile-spawned daemon.  /proc
    # parsing is blocking I/O, so run it in a thread rather than stalling the
    # event loop on every 20 ms tick.
    while not stop.is_set():
        groups.update(await asyncio.to_thread(_descendant_pgids, root_pid))
        try:
            # Wake immediately when cleanup starts instead of paying a full
            # 20 ms sleep after every command.
            await asyncio.wait_for(stop.wait(), timeout=0.02)
        except asyncio.TimeoutError:
            pass


async def sub_command(command, timeoutsec, errinfo, tminfo):
    process = await asyncio.create_subprocess_shell(
        command,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        start_new_session=True,
    )

    groups = {process.pid}
    stop = asyncio.Event()
    tracker = asyncio.create_task(_track_process_groups(process.pid, groups, stop))
    try:
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=timeoutsec)

    except asyncio.TimeoutError as e:
        raise Exception(f"{tminfo} {e}.")
    finally:
        stop.set()
        # A tracker failure or a saturated to_thread pool must never prevent
        # the actual cleanup.
        try:
            await asyncio.wait_for(
                asyncio.gather(tracker, return_exceptions=True), timeout=0.1
            )
        except asyncio.TimeoutError:
            pass
        # su itself can start a new session, so the shell's process group is
        # not enough: kill every group the command tree used, including any
        # nohup/background daemons loaded from the user's login profile.
        for pgid in groups:
            try:
                os.killpg(pgid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
        # Reap the direct child and tear down the pipe transports.  Do NOT
        # call process.stdout.close()/stderr.close(): those are
        # asyncio.StreamReader objects, which have no close() method.
        await process.wait()

    if process.returncode != 0:
        error_msg = stderr.decode(errors="ignore").strip()
        raise Exception(f"{errinfo} {error_msg}")

    return stdout

class PathChecker:
    
    @staticmethod
    def is_absolute_path(path: str) -> bool:
        return Path(path).is_absolute()
    
    @staticmethod
    def is_relative_path(path: str) -> bool:
        return not Path(path).is_absolute()
    
    @staticmethod
    def is_file(path: str) -> Optional[bool]:
        p = Path(path)
        return p.is_file() if p.exists() else None
    
    @staticmethod
    def is_directory(path: str) -> Optional[bool]:
        p = Path(path)
        return p.is_dir() if p.exists() else None
    
    @staticmethod
    def is_filename_only(path: str) -> Optional[bool]:
        p = PurePath(path)
    
        if str(p.parent) != '.':
            return False
        
        if any(sep in path for sep in ('/', '\\')):
            return False
        
        if len(path.parts) > 1:
            return False
        
        if path.anchor:
            return False
        
        return True
    
    @staticmethod
    def is_existed(path: str) -> Optional[bool]:
        p = Path(path)
        return p.exists()
    

def parse_sbatch_out_err(cmd: str, job_id: str | int) -> tuple[str | None, str | None]:
    ...
    """
    Parse --output and --error paths from an sbatch command
    and replace %j with the given job ID.

    :param cmd: sbatch command string
    :param job_id: Slurm job ID
    :return: (output_path, error_path)
    """
    output_path = None
    error_path = None

    tokens = split(cmd)
    job_id = str(job_id)

    it = iter(enumerate(tokens))
    for i, token in it:
        # --output=/path
        if token.startswith("--output="):
            output_path = token.split("=", 1)[1]

        # --output /path
        elif token == "--output" and i + 1 < len(tokens):
            output_path = tokens[i + 1]

        # --error=/path
        elif token.startswith("--error="):
            error_path = token.split("=", 1)[1]

        # --error /path
        elif token == "--error" and i + 1 < len(tokens):
            error_path = tokens[i + 1]

    if output_path:
        output_path = output_path.replace("%j", job_id)
    if error_path:
        error_path = error_path.replace("%j", job_id)

    return output_path, error_path
