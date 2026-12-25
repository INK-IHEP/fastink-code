"""inkterm runtime end-to-end test: real server + real PTYs + real WebSocket client.

This is the coverage the review asked for: server.py / wsproto.py / apps/webssh/*
are exercised together, not just the JobApp plumbing.
"""

import os
import socket
import subprocess
import sys
import time
from pathlib import Path

import pytest

APP_DIR = Path(__file__).parents[1] / "src" / "fastink" / "computing" / "apps" / "inkterm"


def _free_port():
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def _wait_ready(proc, port):
    """等到 /health 真正可用；启动慢时轮询，而不是固定 sleep。"""
    import urllib.request as urlreq

    for _ in range(60):
        if proc.poll() is not None:
            raise RuntimeError(f"inkterm exited before becoming ready: {proc.returncode}")
        try:
            with urlreq.urlopen(f"http://127.0.0.1:{port}/health", timeout=1) as resp:
                if resp.status == 200:
                    return
        except Exception:
            time.sleep(0.25)
    raise RuntimeError("inkterm did not become ready within 15 seconds")


def test_inkterm_runtime_end_to_end():
    port = _free_port()
    env = dict(
        os.environ,
        INKTERM_PORT=str(port),
        INKTERM_KEY="testkey",
        INKTERM_OWNER="tester",
        INKTERM_PUBLIC_PREFIX="/",
        INKTERM_COOKIE_SECURE="0",
    )
    proc = subprocess.Popen(
        ["python3", str(APP_DIR / "server.py")],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
    )
    try:
        # 等应用就绪（不只是 socket 能连上）：CI 上启动慢，直接跑自测会吃到
        # RemoteDisconnected 的启动竞态
        import urllib.request as _urlreq
        for _ in range(60):
            if proc.poll() is not None:
                break
            try:
                with _urlreq.urlopen(f"http://127.0.0.1:{port}/health", timeout=1) as resp:
                    if resp.status == 200:
                        break
            except Exception:
                time.sleep(0.5)
        result = subprocess.run(
            ["python3", str(APP_DIR / "selftest.py"), "--port", str(port), "--key", "testkey"],
            capture_output=True, text=True, timeout=180,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        assert "ALL CHECKS PASSED" in result.stdout
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


def test_close_and_natural_exit_race():
    """自然退出与外部 DELETE 并发：不能二次关闭，也不能留下子进程或崩掉服务。"""
    sys.path.insert(0, str(APP_DIR))
    from selftest import Http, Ws, cookie_of

    port = _free_port()
    env = dict(os.environ, INKTERM_PORT=str(port), INKTERM_KEY="testkey", INKTERM_OWNER="tester", INKTERM_COOKIE_SECURE="0")
    proc = subprocess.Popen(
        ["python3", str(APP_DIR / "server.py")],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
    )
    server_pid = proc.pid
    try:
        http = Http(f"http://127.0.0.1:{port}")
        for _ in range(40):
            try:
                status, _ = http.request("GET", "/health")
                if status == 200:
                    break
            except Exception:
                time.sleep(0.5)

        status, _ = http.auth("testkey")
        assert status == 200
        status, body = http.create()
        sid = body["data"]["session_id"]
        ws = Ws("127.0.0.1", port, cookie_of(http))
        ws.attach(sid)
        ws.read_until(lambda ev: any(k == "control" and p.get("t") == "snapshot" for k, p in ev))

        # 自然退出（shell 自己 exit）与外部 DELETE 几乎同时发生
        ws.write(sid, "exit\n")
        status, body = http.close(sid)
        assert status in (200, 404), status

        # 轮询直到 leftovers 为空、会话列表为空（不用固定 sleep）
        deadline = time.time() + 15
        while time.time() < deadline:
            status, _ = http.request("GET", "/health")
            assert status == 200
            status, body = http.list()
            if body["data"]["sessions"] == []:
                break
            time.sleep(0.3)
        assert body["data"]["sessions"] == []

        # 轮询直到没有存活子进程（自然退出可能慢，固定 sleep 会误判）
        deadline = time.time() + 15
        while True:
            ps = subprocess.run(["ps", "-eo", "pid,ppid,comm"], capture_output=True, text=True)
            leftovers = [
                line for line in ps.stdout.splitlines()
                if line.split() and line.split()[1] == str(server_pid)
                # pkill 结束后的僵尸（<defunct>）不是泄漏：真正要抓的是活着的 shell/命令
                and "<defunct>" not in line
            ]
            if not leftovers or time.time() > deadline:
                break
            time.sleep(0.3)
        assert not leftovers, f"关闭后仍有子进程: {leftovers}"
        ws.close()
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        # 二次关闭会打 OSError: [Errno 9] Bad file descriptor；这里必须一次也没有
        out, _ = proc.communicate(timeout=10)
        assert b"Bad file descriptor" not in out, out[-2000:]


def test_cookie_secure_flag_default_on_and_local_off():
    """生产默认 Secure；INKTERM_COOKIE_SECURE=0 是本地 HTTP 开发的逃生口。"""
    import json as _json
    import urllib.request as _urlreq

    def auth_cookie(port):
        req = _urlreq.Request(
            f"http://127.0.0.1:{port}/auth",
            data=_json.dumps({"key": "testkey"}).encode(), method="POST",
        )
        req.add_header("Content-Type", "application/json")
        with _urlreq.urlopen(req, timeout=10) as resp:
            return resp.headers.get("Set-Cookie", "")

    # 默认（生产）：带 Secure
    port = _free_port()
    env = dict(os.environ, INKTERM_PORT=str(port), INKTERM_KEY="testkey", INKTERM_OWNER="tester")
    proc = subprocess.Popen(["python3", str(APP_DIR / "server.py")], env=env,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    try:
        _wait_ready(proc, port)
        cookie = auth_cookie(port)
        assert "Secure" in cookie, cookie
        assert "HttpOnly" in cookie
        assert "SameSite=Lax" in cookie
    finally:
        proc.terminate()
        proc.wait(timeout=10)

    # 本地 HTTP 开发：可关
    port = _free_port()
    env = dict(env, INKTERM_PORT=str(port), INKTERM_COOKIE_SECURE="0")
    proc = subprocess.Popen(["python3", str(APP_DIR / "server.py")], env=env,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    try:
        _wait_ready(proc, port)
        cookie = auth_cookie(port)
        assert "Secure" not in cookie, cookie
    finally:
        proc.terminate()
        proc.wait(timeout=10)


def test_close_kills_pty_process_group():
    """外部 DELETE 必须连前台命令一起收掉。"""
    sys.path.insert(0, str(APP_DIR))
    from selftest import Http, Ws, cookie_of

    port = _free_port()
    env = dict(os.environ, INKTERM_PORT=str(port), INKTERM_KEY="testkey", INKTERM_OWNER="tester", INKTERM_COOKIE_SECURE="0")
    proc = subprocess.Popen(
        ["python3", str(APP_DIR / "server.py")],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
    )
    try:
        http = Http(f"http://127.0.0.1:{port}")
        for _ in range(40):
            try:
                status, _ = http.request("GET", "/health")
                if status == 200:
                    break
            except Exception:
                time.sleep(0.5)

        status, _ = http.auth("testkey")
        assert status == 200

        status, body = http.create()
        sid = body["data"]["session_id"]
        ws = Ws("127.0.0.1", port, cookie_of(http))
        ws.attach(sid)
        ws.read_until(lambda ev: any(k == "control" and p.get("t") == "snapshot" for k, p in ev))
        ws.write(sid, "sleep 4711 &\n")
        # 用轮询代替固定 sleep：sleep 进程起来才算数
        deadline = time.time() + 15
        while time.time() < deadline:
            before = subprocess.run(["pgrep", "-f", "sleep 4711"], capture_output=True, text=True)
            if before.returncode == 0:
                break
            time.sleep(0.3)
        assert before.returncode == 0, "测试前提：sleep 进程没起来"

        status, body = http.close(sid)
        # 自然退出可能先于 DELETE 关闭会话：200（正常关）与 404（已不存在）都合法
        assert status in (200, 404), status

        # 轮询直到进程组消失（替代固定 3s sleep，CI 慢时也稳）
        deadline = time.time() + 15
        while time.time() < deadline:
            after = subprocess.run(["pgrep", "-f", "sleep 4711"], capture_output=True, text=True)
            if after.returncode != 0:
                break
            time.sleep(0.3)
        assert after.returncode != 0, f"关闭后仍有存活进程: {after.stdout}"
        ws.close()
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
