"""DeepSeek Harness (dsh) — interactive web job.

两种对外入口，由 ``computing.dsh_proxy_port`` 选择：

1. 端口根挂载（推荐，端口非 0）：浏览器 → ``https://<site>:<port>/`` →
   inkfront 会话代理（``resolve_job_proxy`` 查出 worker）→ ``/internal/job-proxy/``
   → worker 的 ``/``。dsh 独占 origin 根，插件写死 ``/plugin/x.js`` 也能用。
2. 路径路由（端口为 0，历史行为）：``https://<site>/dsh/<node>/<port>/<user>/``
   → inkfront 443（``backend.auth()`` 会话鉴权）→ FastINK nginx overlay（剥前缀）
   → worker ``<node>:APP_PORT``。

dsh 没有内置密码，``?token=`` 被它换成自己的 HttpOnly cookie 后 303 到干净
URL；token 每次启动重新生成，作业重启后旧 URL 失效。``dsh web`` 拒绝通配
地址，run.sh 绑定节点的具体 IP。前端资源是相对路径，路径路由下 nginx 必须
**剥掉** 前缀再转发。
"""

from __future__ import annotations

import asyncio
from shlex import quote as shquote
from urllib.parse import quote, urlsplit

from fastink.computing.apps.base import JobApp, ConnectResult
from fastink.computing.apps.registry import register
from fastink.computing.apps import _helpers as H
from fastink.common.logger import logger
from fastink.common.config import get_config


@register
class DshApp(JobApp):
    name = "dsh"
    connect_type = "dsh"
    # run.sh 解析 dsh 横幅里的 token 后自己打印这一行；关键字不依赖 dsh 的
    # 日志措辞，跨版本稳定。
    start_keywords = ["dsh harness listening on"]
    needs_iptables = False
    noenv = False
    # Path-routed per-node reverse proxy; the snippet ships next to run.sh and
    # is rendered by the deploy layer (nginx/locations/dsh.conf).
    nginx_template = "nginx.location.conf"
    request_defaults = {
        "htc": {
            "RequestMemory": 6000,
            "RequestCpus": 1,
        }
    }

    def _public_origin(self) -> str:
        """Site origin used for path routing: https://<host>[:port].

        The app is served under <origin>/dsh/<node>/<port>/<user>/, so the
        same origin feeds dsh's --public-url and --trusted-host; run.sh strips
        the scheme for the latter.
        """
        raw = (H.get_nginx_node() or "").strip()
        if not raw:
            return ""
        if "://" not in raw:
            raw = f"https://{raw}"
        return raw.rstrip("/")

    def _proxy_port(self) -> int:
        """Port of the root-mounted session-proxy entry (0 = path routing)."""
        return int(get_config("computing", "dsh_proxy_port", fallback=0, type=int) or 0)

    def _root_origin(self, origin: str) -> str:
        """``<scheme>://<host>:<dsh_proxy_port>`` — the gateway's dsh entry.

        The site root may carry its own port (``https://localhost:8001``); the
        proxy port replaces it instead of stacking a second one.
        """
        parts = urlsplit(origin)
        host = parts.hostname or ""
        if ":" in host:  # IPv6 literal, urlsplit strips the brackets
            host = f"[{host}]"
        return f"{parts.scheme}://{host}:{self._proxy_port()}"

    async def prepare_submit(self, *, username, uid, job_dir, arguments=None):
        # The job needs the site origin to build its public URL; fail the
        # submission instead of starting a job nobody can reach.
        origin = self._public_origin()
        if not origin:
            raise RuntimeError(
                "computing.nginx_node is empty; dsh needs it for its public URL"
            )
        # run.sh picks its --public-url from this: "root" is the session-proxy
        # entry (origin already carries the proxy port), "path" the per-job
        # /dsh/<node>/<port>/<user>/ route.
        if self._proxy_port():
            origin = self._root_origin(origin)
        ai_base = str(
            get_config("computing", "dsh_ai_base_url", fallback="") or ""
        ).strip()
        if ai_base:
            await self._prepare_ai_key(username=username, job_dir=job_dir)
        parts = [
            "$(ClusterId)",
            origin,
            ai_base or "-",
            "root" if self._proxy_port() else "path",
        ]
        if arguments:
            parts.append(arguments)
        return " ".join(parts)

    async def _prepare_ai_key(self, *, username: str, job_dir: str) -> None:
        """Best-effort: put the user's HEP AI key into the dsh home.

        No key (or no platform plugin) must never block submission — the job
        then simply starts with dsh's own model setup. run.sh seeds the
        provider route only when this key is present.
        """
        try:
            from fastink.auth.platform_api import get_user_api_key

            key = await asyncio.wait_for(
                get_user_api_key(username=username), timeout=10
            )
        except asyncio.TimeoutError:
            logger.warning("[dsh] HEP AI key lookup timed out for %s", username)
            return
        except Exception as exc:
            logger.warning("[dsh] HEP AI key lookup failed for %s: %s", username, exc)
            return
        if not key:
            return
        try:
            await asyncio.to_thread(
                _write_env_key_as_user, username, job_dir, str(key)
            )
        except Exception as exc:
            logger.warning("[dsh] cannot write HEP AI key for %s: %s", username, exc)

    async def connect(self, job_id, uid, cluster_id):
        _, login_info = await H.read_login_info(job_id, uid, cluster_id)
        host = H.parse_info(login_info, "HOST")
        port = H.parse_info(login_info, "PORT")
        token = H.parse_info(login_info, "TOKEN")

        if not host or not port or not token:
            raise H.http_500("No host/port/token in dsh login file")

        origin = self._public_origin()
        # The job records the entry it actually advertises: flipping
        # computing.dsh_proxy_port must not re-point a job that is still
        # running with the other authority (dsh rejects the mismatch).
        public_url = (H.parse_info(login_info, "PUBLIC_URL") or "").rstrip("/")
        if public_url:
            url = f"{public_url}/?token={quote(token, safe='')}"
        else:
            # No recorded entry: the job predates the field, so it runs
            # path-routed no matter what the site config says now.
            if not origin:
                raise H.http_500("computing.nginx_node is empty; cannot build the URL")
            username = H.change_uid_to_username(uid)
            url = f"{origin}/dsh/{host}/{port}/{username}/?token={quote(token, safe='')}"
        return ConnectResult(
            host=host,
            port=port,
            token=token,
            url=url,
            connect_type=self.connect_type,
        )


def _aklog_prefix(username: str) -> str:
    """Give the su shell an AFS token, or an empty prefix if none is available.

    The server process does not hold the user's AFS token; without this the
    ``[ -e "$HOME/.dsh" ]`` probe fails for a real AFS home and the key lands
    in .ink/dsh instead of the home the job will read.
    """
    try:
        from fastink.common.utils import get_krb5cc

        _, _, ccname = get_krb5cc(name=username, krb5=True)
    except Exception:
        ccname = ""
    if not ccname:
        return ""
    return f"export KRB5CCNAME={shquote(ccname)} && aklog 2>/dev/null; "


def _write_env_key_as_user(username: str, target: str, key: str) -> None:
    """Write ``<target>/.dsh-env`` as the job user (0600).

    ``target`` is the job dir. run.sh merges the key into the dsh home it
    actually uses; the submit path must not guess that home (an AFS home is
    invisible to this process without the user's token).
    """
    import subprocess

    prefix = _aklog_prefix(username)
    if not prefix:
        logger.warning(
            "No krb5 ccache for %s; writing the key without aklog", username
        )
    program = (
        f"key = {key!r}\n"
        "import os, sys\n"
        "target = sys.argv[1]\n"
        "path = os.path.join(target, '.dsh-env')\n"
        "fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)\n"
        "os.write(fd, ('HEPAI_API_KEY=' + key + '\\n').encode())\n"
        "os.close(fd)\n"
    )
    try:
        result = subprocess.run(
            ["su", "-s", "/bin/bash", username, "-c",
             f"{prefix}python3 - {shquote(target)}"],
            input=program, text=True, capture_output=True, check=False, timeout=10,
        )
    except subprocess.TimeoutExpired:
        logger.warning("Timed out writing the dsh key for %s", username)
        return
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or "python3 failed")
