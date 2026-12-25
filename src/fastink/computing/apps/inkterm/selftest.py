# -*- coding: utf-8 -*-
"""inkterm POC 端到端自测：REST + WS + 多 tab + 续接 + 回放 + resize + 上限。

用法（先起 server）：
    INKTERM_KEY=testkey python3 selftest.py --port 8090 --key testkey
退出码：0 = 全部通过。
"""
import argparse
import base64
import http.cookiejar
import json
import os
import secrets
import socket
import struct
import sys
import urllib.error
import urllib.request

from wsproto import OP_BINARY, OP_CLOSE, OP_TEXT, accept_key, read_frame


class Check:
    def __init__(self):
        self.failures = []

    def __call__(self, name, ok, detail=""):
        print(f"{'PASS' if ok else 'FAIL'}  {name}{('  -- ' + detail) if detail else ''}", flush=True)
        if not ok:
            self.failures.append(name)


check = Check()


class Http:
    def __init__(self, base, key=None, prefix=""):
        self.base = base
        self.prefix = prefix
        self.jar = http.cookiejar.CookieJar()
        self.opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(self.jar))

    def request(self, method, path, payload=None):
        data = json.dumps(payload).encode() if payload is not None else None
        req = urllib.request.Request(self.base + self.prefix + path, data=data, method=method)
        if data:
            req.add_header("Content-Type", "application/json")
        try:
            with self.opener.open(req, timeout=15) as resp:
                return resp.status, json.loads(resp.read().decode())
        except urllib.error.HTTPError as error:
            try:
                return error.code, json.loads(error.read().decode())
            except Exception:
                return error.code, {}

    def auth(self, key):
        return self.request("POST", "/auth", {"key": key})

    def create(self, cols=100, rows=30, resume=None):
        return self.request("POST", "/webssh/sessions", {"mode": "normal", "cols": cols, "rows": rows, "resume": resume})

    def list(self):
        return self.request("GET", "/webssh/sessions")

    def close(self, sid):
        return self.request("DELETE", f"/webssh/sessions/{sid}")


class Ws:
    def __init__(self, host, port, cookie, prefix=""):
        self.sock = socket.create_connection((host, port), timeout=15)
        key = base64.b64encode(secrets.token_bytes(16)).decode()
        handshake = (
            f"GET {prefix}/webssh/ws HTTP/1.1\r\n"
            f"Host: {host}:{port}\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            "Sec-WebSocket-Version: 13\r\n"
            f"Cookie: {cookie}\r\n\r\n"
        )
        self.sock.sendall(handshake.encode())
        response = b""
        while b"\r\n\r\n" not in response:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise RuntimeError(f"handshake failed: {response!r}")
            response += chunk
        status = response.split(b"\r\n", 1)[0]
        if b"101" not in status:
            raise RuntimeError(f"handshake rejected: {response!r}")
        self.sock.settimeout(20)

    def send(self, message):
        payload = json.dumps(message, ensure_ascii=False).encode()
        mask = secrets.token_bytes(4)
        header = bytearray([0x81])
        n = len(payload)
        if n < 126:
            header.append(0x80 | n)
        elif n < 65536:
            header.append(0x80 | 126)
            header.extend(struct.pack(">H", n))
        else:
            header.append(0x80 | 127)
            header.extend(struct.pack(">Q", n))
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        self.sock.sendall(bytes(header) + mask + masked)

    def recv(self):
        while True:
            fin, opcode, payload = read_frame(self.sock)
            if opcode == OP_CLOSE:
                return ("close", payload)
            if opcode == OP_TEXT:
                return ("control", json.loads(payload.decode()))
            if opcode == OP_BINARY:
                return ("output", payload[1:].decode("utf-8", "replace"))

    def attach(self, sid):
        self.send({"v": 1, "t": "attach", "s": sid})

    def write(self, sid, text):
        self.send({"v": 1, "t": "write", "s": sid, "d": text})

    def resize(self, sid, cols, rows):
        self.send({"v": 1, "t": "resize", "s": sid, "cols": cols, "rows": rows})

    def read_until(self, predicate, limit=120):
        """读到 predicate(events) 为真或读够 limit 帧；返回累计事件。"""
        events = []
        for _ in range(limit):
            kind, payload = self.recv()
            events.append((kind, payload))
            if kind == "close":
                break
            if predicate(events):
                break
        return events

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass


def cookie_of(http):
    for cookie in http.jar:
        if cookie.name == "inkterm_key":
            return f"{cookie.name}={cookie.value}"
    return ""


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8090)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--key", required=True)
    parser.add_argument("--base", default="", help="作业前缀，如 /inkterm/lhws311/8091")
    args = parser.parse_args()
    base = f"http://{args.host}:{args.port}"
    prefix = args.base.rstrip("/")

    http = Http(base, prefix=prefix)
    status, body = http.request("GET", "/health")
    check("health 200", status == 200 and body.get("code") == 200)

    status, body = http.auth("wrong-key")
    check("bad key -> 403", status == 403)
    status, body = http.auth(args.key)
    check("auth ok + cookie", status == 200 and bool(cookie_of(http)))
    cookie = cookie_of(http)

    status, body = http.request("GET", "/whoami")
    check("whoami", status == 200 and bool(body.get("data", {}).get("user")), str(body.get("data")))

    ids = {}
    for name in ("A", "B", "C"):
        status, body = http.create()
        ok = status == 200 and body.get("data", {}).get("session_id")
        check(f"create {name}", ok, str(body))
        if ok:
            ids[name] = body["data"]["session_id"]
    if len(ids) != 3:
        print("cannot continue without 3 sessions", flush=True)
        sys.exit(1)

    status, body = http.list()
    check("list 3 sessions", status == 200 and len(body["data"]["sessions"]) == 3)

    sockets = {}
    for name, sid in ids.items():
        ws = Ws(args.host, args.port, cookie, prefix)
        ws.attach(sid)
        events = ws.read_until(lambda ev: any(k == "control" and p.get("t") == "snapshot" for k, p in ev))
        check(f"{name} snapshot", any(k == "control" and p.get("t") == "snapshot" for k, p in events))
        sockets[name] = ws

    a = sockets["A"]
    a.write(ids["A"], "echo MARKER_A; stty size\n")
    events = a.read_until(lambda ev: any(k == "output" and "30 100" in p for k, p in ev), limit=200)
    check("A echoes command output", any(k == "output" and "MARKER_A" in p for k, p in events))
    check("A initial size 100x30", any(k == "output" and "30 100" in p for k, p in events),
          str([p for k, p in events if k == "output"])[-200:])

    a.resize(ids["A"], 120, 40)
    a.write(ids["A"], "stty size\n")
    events = a.read_until(lambda ev: any(k == "output" and "40 120" in p for k, p in ev))
    check("A resize to 120x40", any(k == "output" and "40 120" in p for k, p in events),
          str([p for k, p in events if k == "output"])[-200:])

    # 断开 A，再 resume：应是同一个 PTY，且历史里能看到 MARKER_A
    a.close()
    status, body = http.create(resume=ids["A"])
    check("resume A reused", status == 200 and body["data"].get("reused") is True, str(body))
    a2 = Ws(args.host, args.port, cookie, prefix)
    a2.attach(ids["A"])
    events = a2.read_until(lambda ev: any(k == "output" and "MARKER_A" in p for k, p in ev))
    check("resume replays history", any(k == "output" and "MARKER_A" in p for k, p in events),
          str([p for k, p in events if k == "output"])[:200])
    a2.write(ids["A"], "echo STILL_ALIVE\n")
    events = a2.read_until(lambda ev: any(k == "output" and "STILL_ALIVE" in p for k, p in ev))
    check("resumed PTY still runs", any(k == "output" and "STILL_ALIVE" in p for k, p in events))
    sockets["A"] = a2

    # B 和 C 此时应仍在运行：证明多 tab 互不干扰
    sockets["C"].write(ids["C"], "echo MARKER_C\n")
    events = sockets["C"].read_until(lambda ev: any(k == "output" and "MARKER_C" in p for k, p in ev))
    check("C independent of A/B", any(k == "output" and "MARKER_C" in p for k, p in events))

    status, body = http.close(ids["B"])
    check("close B", status == 200 and body.get("data", {}).get("success") is True, str(body))
    status, body = http.list()
    check("list after close = 2", status == 200 and len(body["data"]["sessions"]) == 2)

    ghost = Ws(args.host, args.port, cookie, prefix)
    ghost.attach(ids["B"])
    events = ghost.read_until(lambda ev: any(k == "control" and p.get("t") == "error" for k, p in ev), limit=8)
    check("attach to closed session rejected", any(
        k == "control" and p.get("code") == "SESSION_NOT_FOUND" for k, p in events), str(events))
    ghost.close()

    # 再建到上限（已有 A、C 两个）：第 9 个应 429
    extra = []
    for index in range(6):
        status, body = http.create()
        if status == 200:
            extra.append(body["data"]["session_id"])
    status, body = http.create()
    check("9th session -> 429 with list", status == 429 and bool(body.get("data", {}).get("sessions")), str(status))
    for sid in extra + [ids["A"], ids["C"]]:
        http.close(sid)

    status, body = http.list()
    check("cleanup leaves 0", status == 200 and len(body["data"]["sessions"]) == 0, str(body))

    print()
    if check.failures:
        print(f"{len(check.failures)} FAILED: {check.failures}", flush=True)
        sys.exit(1)
    print("ALL CHECKS PASSED", flush=True)


if __name__ == "__main__":
    main()
