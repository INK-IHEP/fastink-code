"""inkterm — user-private character-terminal job (one workspace per user).

The job runs as the submitting user and serves a local PTY over REST + WS;
there is no SSH login step and no stored cluster password.  Authentication is
the inkfront session at hop 1 plus a per-job key exchanged for an HttpOnly
cookie (hop 2 is a plain proxy, exactly like vscode/vnc).

Entry shape: prefix route ``https://<site>/inkterm/<node>/<port>/`` with **no
username segment**, matching vscode/vnc (``/vnc/<host>/<port>/vnc.html``).
``prepare_submit`` passes the site origin and the owner username to run.sh;
``connect`` reads them back from ``app_login.info``.
"""

from __future__ import annotations

from fastink.common.config import get_config
from fastink.common.logger import logger
from fastink.computing.adapter.strategy import get_scheduler
from fastink.computing.apps.base import JobApp, ConnectResult
from fastink.computing.apps.registry import register
from fastink.computing.apps import _helpers as H


@register
class InktermApp(JobApp):
    name = "inkterm"
    connect_type = "inkterm"
    # run.sh prints this once /health answers, so the keyword does not depend
    # on any third-party log wording.
    start_keywords = ["[INK] inkterm ready"]
    needs_iptables = False
    # The terminal is a login shell, not an API-side environment: start clean
    # and let the user's own dotfiles set PATH etc.
    noenv = True
    # Open to every logged-in user; the singleton-per-user rule lives in
    # prepare_submit / the portal tile, not in the permission table.
    submit_permission = None
    nginx_template = "nginx.location.conf"
    # server.py + its stdlib runtime package, uploaded next to run.sh.
    extra_files = [
        "server.py",
        "wsproto.py",
        "apps/__init__.py",
        "apps/webssh/__init__.py",
        "apps/webssh/protocol.py",
        "apps/webssh/inbound.py",
        "apps/webssh/history.py",
        "apps/webssh/session.py",
        "apps/webssh/stream_decode.py",
        "apps/webssh/terminal_size.py",
        "apps/webssh/THIRD_PARTY_NOTICES.md",
    ]
    request_defaults = {
        "htc": {
            "RequestMemory": 2000,
            "RequestCpus": 1,
        }
    }

    def _public_origin(self) -> str:
        """Site origin (https://<host>[:port]) used for the prefix route."""
        raw = (H.get_nginx_node() or "").strip()
        if not raw:
            return ""
        if "://" not in raw:
            raw = f"https://{raw}"
        return raw.rstrip("/")

    async def prepare_submit(
        self, *, username, uid, job_dir, arguments=None, cluster_id=None
    ):
        # 一用户一作业：存在 RUNNING 的 inkterm 作业就拒绝重复提交。
        # 磁贴的 hasExistingJobs 只是前端提示，直接调 API 也必须被挡住。
        # 提交路径会传本次 cluster_id，只查对应调度器：IHEP 同时配置 HTC/Slurm，
        # HTC 提交不能被一个不可用的 sacct 挡住。缺省回退到 configured clusters，
        # 兼容直接调用 hook 的旧代码与测试。
        if cluster_id is not None:
            if cluster_id not in ("htcondor", "slurm"):
                raise RuntimeError(f"inkterm does not support cluster {cluster_id!r}")
            clusters = [cluster_id]
        else:
            configured = get_config("computing", "cluster_list", fallback=["htcondor"])
            if isinstance(configured, str):
                configured = [item.strip() for item in configured.split(",") if item.strip()]
            clusters = [name for name in (configured or []) if name in ("htcondor", "slurm")]
        if not clusters:
            raise RuntimeError("inkterm cannot enforce its singleton rule without a scheduler")

        jobs = []
        errors = []
        for scheduler_name in clusters:
            try:
                scheduler = get_scheduler(scheduler_name, username)
                jobs.extend(await scheduler.query_job(self.name) or [])
            except Exception as error:
                errors.append(f"{scheduler_name}: {type(error).__name__}")
        if errors:
            # 单例规则必须 fail closed；查询失败时放行会让直接 API 提交绕过限制。
            logger.warning(f"[inkterm] singleton check failed for {username}: {errors}")
            raise RuntimeError(
                "Unable to verify existing inkterm jobs; please retry later "
                f"({', '.join(errors)})"
            )
        running = [j for j in jobs if j.get("jobStatus") == "RUNNING"]
        if running:
            raise RuntimeError(
                f"You already have a running inkterm job (jobId={running[0].get('jobId')}); "
                "connect to it instead of submitting a new one."
            )
        origin = self._public_origin()
        if not origin:
            raise RuntimeError(
                "computing.nginx_node is empty; inkterm needs it for its public prefix"
            )
        parts = ["$(ClusterId)", origin, username]
        if arguments:
            parts.append(arguments)
        return " ".join(parts)

    async def connect(self, job_id, uid, cluster_id):
        _, login_info = await H.read_login_info(job_id, uid, cluster_id)
        host, port = H.parse_hostport(login_info)
        token = H.parse_info(login_info, "KEY") or H.parse_info(login_info, "TOKEN")
        public_url = (H.parse_info(login_info, "PUBLIC_URL") or "").rstrip("/")

        if not host or not port or not token:
            raise H.http_500("No host/port/key in inkterm login file")
        if not public_url:
            origin = self._public_origin()
            if not origin:
                raise H.http_500("computing.nginx_node is empty; cannot build the URL")
            public_url = f"{origin}/inkterm/{host}/{port}"

        # url 不带 ?key=：前端只走 POST /auth 的 body 换 cookie，URL 里不放 key
        # （历史/referrer/日志都少一处泄露面）。key 仍随 ConnectResult.token 返回。
        url = public_url
        return ConnectResult(
            host=host,
            port=port,
            token=token,
            url=url,
            connect_type=self.connect_type,
            # The portal page builds its WS/REST base from this instead of
            # parsing the URL; it is the job's own recorded entry, not config.
            # 必须是**路径前缀**，不能带 scheme/host：前端是 location.host + base 拼 WS 地址，
            # 给绝对 URL 会拼出 wss://<portal>/<scheme>://... 这种死链。
            extra={"base": f"/inkterm/{host}/{port}"},
        )
