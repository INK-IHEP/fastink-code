# -*- coding: utf-8 -*-
"""inkterm POC：stdlib-only 的 PTY-over-WebSocket 服务（Python 3.9）。

一个作业 = 一个 workspace；workspace 内多个 tab = 多个 PTY（session）。
复用 server/src/apps/webssh 的 protocol / inbound / history / session 四个模块，
只把 SSH manager 换成本地 PTY manager，把 FastAPI 路由换成 stdlib HTTP + WS。

用法：
    INKTERM_PORT=8090 python3 server.py
    INKTERM_KEY=<secret> python3 server.py   # 不传则启动时随机生成并打印
"""
import asyncio
import getpass
import json
import os
import secrets
import subprocess
import threading
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlparse

from apps.webssh.inbound import (
    CLOSE_CODE_BUSY, CLOSE_CODE_INTERNAL, CLOSE_CODE_NORMAL, CLOSE_CODE_POLICY,
    CLOSE_CODE_TOO_LARGE, MAX_INBOUND_MESSAGE_BYTES, InboundProtection, measure_utf8,
)
from apps.webssh.protocol import (
    PROTOCOL_VERSION, ProtocolError, decode_control, error_message, validate_client_message,
)
from apps.webssh.session import (
    MODE_ADMIN, STATUS_CLOSED, InboundWaitTimeoutError, SessionClosedError,
    SessionLimitError, SessionRegistry, Subscriber, SubscriberLimitError,
    WebSocketDisconnect,
)
from apps.webssh.stream_decode import Utf8StreamDecoder
from apps.webssh.terminal_size import apply_terminal_size
from wsproto import RawWebSocket, upgrade


# ---------------------------------------------------------------- 全局事件循环

LOOP = asyncio.new_event_loop()
threading.Thread(target=LOOP.run_forever, daemon=True, name="inkterm-loop").start()


def run_on_loop(coro, timeout=30):
    return asyncio.run_coroutine_threadsafe(coro, LOOP).result(timeout=timeout)


# ---------------------------------------------------------------- 本地 PTY manager


class LocalPtyManager:
    """session.py 需要的 manager 形状：handle_websocket + active_sessions + 锁 + 清理入口。

    与 WebSSHManager 的差别只有一处：SSH 连远端，这里 fork 本机登录 shell。
    """

    def __init__(self):
        import pty  # noqa: F401 -- 只在 Unix 上有意义，作业环境就是 Unix
        self.active_sessions = {}
        self._sessions_lock = threading.Lock()
        # master_fd 的"查字段→关闭"必须原子化，且不能与 _sessions_lock 同一把：
        # _cleanup_session 已经持有它，再用会死锁。
        self._fd_lock = threading.Lock()

    # -- 进程生命周期 --

    @staticmethod
    def _login_shell():
        try:
            shell = subprocess.run(
                ["getent", "passwd", getpass.getuser()],
                capture_output=True, text=True, timeout=5,
            ).stdout.rstrip("\n").split(":")[-1]
            if shell and os.path.exists(shell):
                return shell
        except Exception:
            pass
        return os.environ.get("SHELL") or "/bin/bash"

    async def _start_shell(self, data, cols, rows):
        import fcntl
        import pty
        import signal
        import termios

        if data["connected"]:
            return
        # getent/passwd 是阻塞调用，放到线程池，不占 asyncio 事件循环
        shell = await data["loop"].run_in_executor(None, self._login_shell)
        pid, master_fd = pty.fork()
        if pid == 0:  # child
            # 只给 shell 必要的环境：作业的 key/前缀绝不能泄进用户的终端（`env` 就能看见）
            child_env = {
                k: v for k, v in os.environ.items()
                if k not in ("INKTERM_KEY", "INKTERM_PUBLIC_PREFIX", "PYTHONPATH")
            }
            child_env["TERM"] = "xterm-256color"
            os.execvpe(shell, [shell, "-l"], child_env)
            os._exit(127)  # pragma: no cover

        apply_terminal_size(master_fd, cols, rows)
        data.update({"connected": True, "pid": pid, "master_fd": master_fd})
        reader = threading.Thread(
            target=self._read_loop, args=(data,), name=f"pty-{pid}", daemon=True
        )
        data["reader"] = reader
        reader.start()

    def _read_loop(self, data):
        channel = data["websocket"]
        loop = data["loop"]
        fd = data["master_fd"]
        decoder = Utf8StreamDecoder()
        try:
            while not data.get("closing"):
                try:
                    chunk = os.read(fd, 65536)
                except OSError:
                    break
                if not chunk:
                    break
                text = decoder.feed(chunk)
                if text:
                    asyncio.run_coroutine_threadsafe(channel.send_text(text), loop)
            tail = decoder.feed(b"", final=True)
            if tail:
                asyncio.run_coroutine_threadsafe(channel.send_text(tail), loop)
        finally:
            with self._fd_lock:
                if data.get("master_fd") is not None:
                    try:
                        os.close(fd)
                    except OSError:
                        pass
                    data["master_fd"] = None
            try:
                os.waitpid(data["pid"], 0)
            except OSError:
                pass
            loop.call_soon_threadsafe(channel.end_session)

    def _write_sync(self, data, text):
        # 与 close 同一把锁：写/resize 不能碰上正在关闭的 fd。
        # 在 executor 线程里执行：前台进程不读 stdin 时，阻塞写不能停住事件循环。
        with self._fd_lock:
            fd = data.get("master_fd")
            if fd is None or data.get("closing") or not text:
                return
            try:
                os.write(fd, text.encode("utf-8"))
            except OSError as error:
                print(f"[pty] write failed: {error}")

    async def _write(self, data, text):
        if text:
            await data["loop"].run_in_executor(None, self._write_sync, data, text)

    def _stop_shell(self, data):
        if data.get("closing"):
            return
        data["closing"] = True
        pid = data.get("pid")
        if pid:
            import signal
            # pty.fork 的子进程是 session leader：要连前台命令一起收，而不是只杀 shell。
            # 先 SIGTERM 整个进程组，2 秒后 SIGKILL 兜底，避免读线程永远等在 waitpid 上。
            # pty.fork 的子进程是 session leader：bash 的后台作业（&）是另一个进程组，
            # os.killpg(shell_pid) 收不到它们。按**会话**杀才能连前台/后台命令一起收。
            # pkill 放进线程池：_stop_shell 可能在事件循环上被调用，
            # 同步 subprocess.run 会把整个循环卡住 3 秒。
            data["loop"].run_in_executor(None, _term_session, pid)
            data["loop"].call_later(
                2.0, lambda: data["loop"].run_in_executor(None, _kill_group, pid)
            )
        with self._fd_lock:
            fd = data.get("master_fd")
            data["master_fd"] = None
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass

    # -- session 层入口 --

    async def handle_websocket(self, channel, uid, username, password=None, use_admin_host=False):
        ws_uuid = str(uuid.uuid4())
        loop = asyncio.get_running_loop()
        data = {
            "websocket": channel, "uid": uid, "username": username, "loop": loop,
            "connected": False, "closing": False, "pid": None, "master_fd": None,
        }
        with self._sessions_lock:
            self.active_sessions[ws_uuid] = data
        await channel.accept()
        try:
            while True:
                text = await channel.receive_text()
                try:
                    message = json.loads(text)
                except (TypeError, ValueError):
                    await channel.send_text("Data parsing failed")
                    continue
                op = message.get("operate")
                if op == "ping":
                    continue
                if op == "connect":
                    await self._start_shell(data, message.get("cols") or 80, message.get("rows") or 24)
                elif op == "command":
                    await self._write(data, message.get("command") or "")
                elif op == "terminal_config":
                    with self._fd_lock:
                        apply_terminal_size(
                            data.get("master_fd"), message.get("cols"), message.get("rows")
                        )
                elif op == "status":
                    await channel.send_text(json.dumps({"connected": data["connected"]}))
        except WebSocketDisconnect:
            pass
        except Exception as error:
            print(f"[pty] connection logic error: {type(error).__name__}: {error}")
        finally:
            self._stop_shell(data)
            self._cleanup_session(ws_uuid)

    def _cleanup_session(self, ws_uuid):
        """摘除登记、标记 closing，并**就地杀掉**该会话的进程组。

        外部 DELETE 走的就是这条路：如果只标记 closing 而不杀，读线程可能永远
        阻塞在 os.read 上，shell 与前台命令就一直活着（review 抓到的泄漏）。
        """
        with self._sessions_lock:
            data = self.active_sessions.pop(ws_uuid, None)
            if data is None:
                return
            # 先杀再标记：_stop_shell 遇到 closing=True 会直接早退，
            # 顺序反了的话外部 DELETE 就永远杀不到进程。
            self._stop_shell(data)
            data["closing"] = True
            data["connected"] = False


manager = LocalPtyManager()
session_registry = SessionRegistry(manager, idle_timeout=900.0, max_per_user=8)
inbound_protection = InboundProtection()



def _strip_prefix(path):
    """按 run.sh 给的公网前缀剥掉路径头（生产里由 hop2 剥；这里兼容本地直连）。

    INKTERM_PUBLIC_PREFIX 为空或 "/" 时原样返回。
    """
    prefix = os.environ.get("INKTERM_PUBLIC_PREFIX", "").rstrip("/")
    if prefix and path.startswith(prefix + "/"):
        return path[len(prefix):]
    return path


def _identity():
    # 作业 owner 由 run.sh 通过 INKTERM_OWNER 传入；本地 POC 回退到运行用户。
    user = os.environ.get("INKTERM_OWNER") or getpass.getuser()
    return user, ""


def _term_session(pid):
    """在线程池里按会话 SIGTERM（占线程，不占事件循环）。失败退回只杀 shell。"""
    import signal
    try:
        subprocess.run(["pkill", "-TERM", "-s", str(pid)], check=False, timeout=3)
    except Exception:
        try:
            os.kill(pid, signal.SIGTERM)
        except OSError:
            pass


def _kill_group(pid):
    """_stop_shell 的 2 秒兜底：会话还在就按会话 SIGKILL，进程已没就忽略。"""
    try:
        subprocess.run(["pkill", "-KILL", "-s", str(pid)], check=False, timeout=3)
    except Exception:
        pass


def _touch_heartbeat():
    """任何客户端输入都算活跃（看门狗靠这个 mtime 续期）。失败不影响终端。"""
    path = os.environ.get("INK_HEARTBEAT_FILE")
    if not path:
        return
    try:
        with open(path, "a"):
            os.utime(path, None)
    except OSError:
        pass


# ---------------------------------------------------------------- WS 接收循环


class _StopConnection(Exception):
    pass


def _reply_error(subscriber, code, message, fatal=False, close_code=None):
    subscriber.send_control(error_message(code, message, fatal))
    if fatal:
        subscriber.close(close_code or CLOSE_CODE_POLICY)


def _read_message(event, guard, attached, subscriber):
    if event["type"] == "websocket.disconnect":
        raise WebSocketDisconnect(event.get("code", 1000))
    text = event.get("text")
    if text is None:
        data = event.get("bytes") or b""
        reason, retry_ms = guard.charge_message(len(data))
        if reason:
            _reply_error(subscriber, "RATE_LIMITED", "Too many client messages", True, CLOSE_CODE_BUSY)
            raise _StopConnection()
        _reply_error(subscriber, "BAD_FRAME", "Client frames must be UTF-8 text")
        return None
    size, too_large = measure_utf8(text, MAX_INBOUND_MESSAGE_BYTES)
    if too_large:
        _reply_error(subscriber, "MESSAGE_TOO_LARGE", "Message exceeds the 1 MiB limit", True, CLOSE_CODE_TOO_LARGE)
        raise _StopConnection()
    reason, retry_ms = guard.charge_message(size)
    if reason:
        _reply_error(subscriber, "RATE_LIMITED", "Too many client messages", True, CLOSE_CODE_BUSY)
        raise _StopConnection()
    try:
        message = decode_control(text)
        validate_client_message(message)
    except ProtocolError as error:
        _reply_error(subscriber, error.code, str(error))
        return None
    return message


async def _attach(subscriber, username, session_id, protection):
    target = session_registry.find(session_id)
    if target is None:
        _reply_error(subscriber, "SESSION_NOT_FOUND", "Session not found", True, CLOSE_CODE_POLICY)
        return None, True
    if target.uid != username:
        _reply_error(subscriber, "FORBIDDEN", "Session belongs to another user", True, CLOSE_CODE_POLICY)
        return None, True
    if target.mode == MODE_ADMIN:
        _reply_error(subscriber, "FORBIDDEN", "admin mode is not supported here", True, CLOSE_CODE_POLICY)
        return None, True
    if target.status == STATUS_CLOSED:
        _reply_error(subscriber, "SESSION_NOT_FOUND", "Session not found", True, CLOSE_CODE_POLICY)
        return None, True
    if not target.can_attach(subscriber):
        _reply_error(subscriber, "SUBSCRIBER_LIMIT", "Too many active subscribers", True, CLOSE_CODE_BUSY)
        return None, True
    allowed, _ = protection.take_history(username)
    if not allowed:
        _reply_error(subscriber, "ATTACH_RATE_LIMITED", "Too many attachments", True, CLOSE_CODE_BUSY)
        return None, True
    try:
        target.attach(subscriber)
    except (SessionClosedError, SubscriberLimitError):
        _reply_error(subscriber, "SESSION_NOT_FOUND", "Session not found", True, CLOSE_CODE_POLICY)
        return None, True
    return target, False


async def _handle(message, subscriber, username, attached, guard, protection):
    kind = message["t"]
    # 保活 ping 不是用户活跃：只有真实输入/附着/resize 才重置空闲计时。
    # 否则一个忘了关的标签页会被 20s 一次的心跳喂到 max_hours。
    if kind != "ping":
        _touch_heartbeat()
    if kind == "ping":
        subscriber.send_control({"v": PROTOCOL_VERSION, "t": "pong"})
    elif kind == "detach":
        if attached is not None:
            attached.detach(subscriber)
        attached = None
    elif kind == "attach":
        reason, _ = guard.charge_attach()
        if reason:
            _reply_error(subscriber, "ATTACH_RATE_LIMITED", "Too many attachments", True, CLOSE_CODE_BUSY)
            return attached, True
        if attached is not None and message["s"] == attached.id and attached.status != STATUS_CLOSED:
            return attached, False
        if attached is not None:
            attached.detach(subscriber)
        attached, finished = await _attach(subscriber, username, message["s"], protection)
        if finished:
            return None, True
    else:
        if attached is None or message["s"] != attached.id:
            _reply_error(subscriber, "NOT_ATTACHED", "Attach to the session first")
        else:
            try:
                await attached.submit_async(message)
            except InboundWaitTimeoutError:
                _reply_error(subscriber, "INPUT_BUSY", "Session input is busy", True, CLOSE_CODE_BUSY)
                return attached, True
            except SessionClosedError:
                _reply_error(subscriber, "SESSION_NOT_FOUND", "Session not found", True, CLOSE_CODE_POLICY)
                return None, True
    return attached, False


async def _wait_sender(sender, timeout=5.0):
    """等发送协程把队列里的帧（fatal error 和随后的 close）发完；超时就不再等。

    没有这一步，接收循环一结束就 cancel 发送协程，fatal 错误帧和 1008 关闭码都会丢。"""
    if sender is not None:
        await asyncio.wait({sender}, timeout=timeout)


async def _serve_client(raw, subscriber, username, sender, guard, protection):
    attached = None
    try:
        while True:
            event = await raw.receive()
            if event["type"] == "websocket.disconnect":
                break
            message = _read_message(event, guard, attached, subscriber)
            if message is None:
                continue
            attached, finished = await _handle(message, subscriber, username, attached, guard, protection)
            if finished:
                await _wait_sender(sender)
                break
    except _StopConnection:
        await _wait_sender(sender)
    except WebSocketDisconnect:
        pass
    except Exception as error:
        print(f"[ws] handler error: {type(error).__name__}: {error}")
        _reply_error(subscriber, "INTERNAL", "Internal server error", True, CLOSE_CODE_INTERNAL)
        await _wait_sender(sender)
    finally:
        if attached is not None:
            attached.detach(subscriber)


async def _serve_ws(raw, username, protection):
    subscriber = Subscriber(raw.send_text, raw.send_bytes, raw.close)
    guard = protection.new_connection()
    sender = asyncio.create_task(subscriber.run())
    receiver = asyncio.create_task(_serve_client(raw, subscriber, username, sender, guard, protection))
    try:
        await asyncio.wait({sender, receiver}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        sender.cancel()
        receiver.cancel()
        await asyncio.gather(sender, receiver, return_exceptions=True)
        try:
            await raw.close(CLOSE_CODE_NORMAL)
        except Exception:
            pass


# ---------------------------------------------------------------- HTTP / REST


class Handler(BaseHTTPRequestHandler):
    server_version = "inkterm-poc/0.1"
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        # 不记录 query 串（key 可能在里面）
        print(f"[http] {self.command} {urlparse(self.path).path}")

    # -- 工具 --

    def _json(self, payload, status=200, headers=None):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)

    def _body(self):
        length = int(self.headers.get("Content-Length") or 0)
        if not length:
            return {}
        try:
            return json.loads(self.rfile.read(length).decode("utf-8"))
        except (TypeError, ValueError):
            return {}

    def _authorized(self):
        expected = os.environ.get("INKTERM_KEY", "")
        if not expected:
            return True
        cookie = self.headers.get("Cookie") or ""
        for part in cookie.split(";"):
            part = part.strip()
            if part.startswith("inkterm_key="):
                return part.split("=", 1)[1] == expected
        return False

    def _unauthorized(self):
        self._json({"code": 401, "msg": "invalid or missing key cookie", "data": None}, status=401)

    # -- 路由 --

    def do_GET(self):
        path = _strip_prefix(urlparse(self.path).path)
        if path == "/health":
            self._json({"code": 200, "msg": "ok", "data": {"status": "ok"}})
        elif path == "/whoami":
            if not self._authorized():
                return self._unauthorized()
            user, _ = _identity()
            self._json({"code": 200, "msg": "ok", "data": {
                "user": user,
                "job_id": os.environ.get("INKTERM_JOB_ID", "poc"),
                "node": os.uname().nodename,
            }})
        elif path == "/webssh/sessions":
            if not self._authorized():
                return self._unauthorized()
            self._list_sessions()
        elif path == "/webssh/ws":
            if not self._authorized():
                return self._unauthorized()
            self._serve()
        else:
            self.send_error(404)

    def do_POST(self):
        path = _strip_prefix(urlparse(self.path).path)
        if path == "/auth":
            self._auth()
        elif path == "/webssh/sessions":
            if not self._authorized():
                return self._unauthorized()
            self._create_session()
        else:
            self.send_error(404)

    def do_DELETE(self):
        path = _strip_prefix(urlparse(self.path).path)
        if path.startswith("/webssh/sessions/"):
            if not self._authorized():
                return self._unauthorized()
            self._close_session(unquote(path[len("/webssh/sessions/"):]))
        else:
            self.send_error(404)

    # -- 端点 --

    def _auth(self):
        _touch_heartbeat()
        body = self._body()
        expected = os.environ.get("INKTERM_KEY", "")
        if expected and body.get("key") != expected:
            return self._json({"code": 403, "msg": "bad key", "data": None}, status=403)
        prefix = os.environ.get("INKTERM_PUBLIC_PREFIX", "/")
        # 生产默认 Secure；本地 HTTP 开发/自测可用 INKTERM_COOKIE_SECURE=0 关掉，
        # 否则 CookieJar 在 http 下根本不存/不回这个 cookie（表现为 401）。
        secure = "" if os.environ.get("INKTERM_COOKIE_SECURE", "1") == "0" else "; Secure"
        cookie = f"inkterm_key={expected}; Path={prefix}; HttpOnly{secure}; SameSite=Lax"
        self._json({"code": 200, "msg": "ok", "data": {"ok": True}}, headers={"Set-Cookie": cookie})

    def _list_sessions(self):
        user, _ = _identity()

        def work():
            session_registry.ensure_sweeping()
            return {"sessions": [s.summary() for s in session_registry.list(user)]}

        try:
            data = run_on_loop(_await(work))
            self._json({"code": 200, "msg": "ok", "data": data})
        except Exception as error:
            self._json({"code": 500, "msg": str(error), "data": None}, status=500)

    def _create_session(self):
        body = self._body()
        user, _ = _identity()
        mode = body.get("mode") or "normal"
        cols = int(body.get("cols") or 80)
        rows = int(body.get("rows") or 24)
        resume = body.get("resume")

        def work():
            session_registry.ensure_sweeping()
            session, reused = session_registry.create(
                user, user, "", mode, cols, rows, resume_id=resume
            )
            return {"session_id": session.id, "status": session.status, "reused": reused}

        try:
            data = run_on_loop(_await(work))
            self._json({"code": 200, "msg": "ok", "data": data})
        except SessionLimitError as error:
            self._json(
                {"code": 429, "msg": "Too many terminal sessions",
                 "data": {"sessions": [s.summary() for s in error.sessions]}},
                status=429,
            )
        except Exception as error:
            self._json({"code": 500, "msg": str(error), "data": None}, status=500)

    def _close_session(self, session_id):
        user, _ = _identity()

        def work():
            return session_registry.close(session_id, user)

        try:
            ok = run_on_loop(_await(work))
            if not ok:
                return self._json({"code": 404, "msg": "Session not found", "data": None}, status=404)
            self._json({"code": 200, "msg": "ok", "data": {"success": True}})
        except Exception as error:
            self._json({"code": 500, "msg": str(error), "data": None}, status=500)

    def _serve(self):
        sock = upgrade(self)
        if sock is None:
            return
        # asyncio.Queue 必须在事件循环所在线程里构造（3.9 的 Queue 会抓当前 loop）
        raw = run_on_loop(_await(lambda: RawWebSocket(sock, LOOP)), timeout=10)
        user, _ = _identity()
        future = asyncio.run_coroutine_threadsafe(_serve_ws(raw, user, inbound_protection), LOOP)
        try:
            raw.pump()
        finally:
            # WS 结束后必须关掉这条连接：HTTP/1.1 keep-alive 会让 handler
            # 继续 readline 等下一个请求，把一条已升级的连接当成普通 HTTP 用。
            self.close_connection = True
            try:
                future.result(timeout=30)
            except Exception:
                future.cancel()


async def _await(fn):
    return fn()


def main():
    port = int(os.environ.get("INKTERM_PORT", "8090"))
    host = os.environ.get("INKTERM_HOST", "127.0.0.1")
    if not os.environ.get("INKTERM_KEY"):
        os.environ["INKTERM_KEY"] = secrets.token_urlsafe(32)
    print(f"[inkterm-poc] user={getpass.getuser()} shell={LocalPtyManager._login_shell()}", flush=True)
    # key 只走 app_login.info 与 connect()，绝不打印到作业日志
    print(f"[inkterm-poc] listening on http://{host}:{port}  key=<redacted>", flush=True)
    print("[inkterm-poc] endpoints: POST /auth, GET/POST/DELETE /webssh/sessions, GET /webssh/ws, GET /health, GET /whoami", flush=True)
    server = ThreadingHTTPServer((host, port), Handler)
    server.event_loop = LOOP
    server.daemon_threads = True
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        server.shutdown()


if __name__ == "__main__":
    main()
