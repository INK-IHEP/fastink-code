# -*- coding: utf-8 -*-
"""最小 WebSocket 实现（RFC 6455，stdlib only，Python 3.9）。

POC 专用：不做扩展/压缩，控制帧 <=125 字节，数据帧支持 16/64 位长度与分片重组。
对外提供 ``RawWebSocket``：一个把阻塞 socket 适配成
``receive()/send_text()/send_bytes()/close()`` 异步接口的对象，
形状刻意贴近 starlette 的 WebSocket，便于复用 session 层的接收循环。
"""
import asyncio
import base64
import hashlib
import json
import os
import struct
import threading

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

# 单帧上限（与入站消息 1 MiB 限制一致）：没有它，认证用户声明一个超大 length
# 就能让服务端无限读/分配，耗尽 worker 内存。
MAX_FRAME_BYTES = 1024 * 1024
# 网络泵与协议处理之间也必须有限流：无界队列会在会话输入阻塞时持续吃内存。
MAX_INCOMING_MESSAGES = 64
INCOMING_POST_TIMEOUT = 3.0

OP_CONT, OP_TEXT, OP_BINARY, OP_CLOSE, OP_PING, OP_PONG = 0x0, 0x1, 0x2, 0x8, 0x9, 0xA


def accept_key(client_key: str) -> str:
    return base64.b64encode(hashlib.sha1((client_key + WS_GUID).encode("ascii")).digest()).decode("ascii")


class ProtocolFailure(Exception):
    pass


def _read_exact(sock, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("socket closed")
        buf.extend(chunk)
    return bytes(buf)


def read_frame(sock):
    """读一帧，返回 (fin, opcode, payload)。客户端到服务端必须带掩码。"""
    b1, b2 = _read_exact(sock, 2)
    fin = bool(b1 & 0x80)
    opcode = b1 & 0x0F
    masked = bool(b2 & 0x80)
    length = b2 & 0x7F
    if length == 126:
        length = struct.unpack(">H", _read_exact(sock, 2))[0]
    elif length == 127:
        length = struct.unpack(">Q", _read_exact(sock, 8))[0]
    if length > MAX_FRAME_BYTES:
        raise ProtocolFailure(f"frame exceeds the {MAX_FRAME_BYTES}-byte limit")
    mask = _read_exact(sock, 4) if masked else b""
    payload = _read_exact(sock, length) if length else b""
    if masked:
        payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    return fin, opcode, payload


def write_frame(sock, lock, opcode: int, payload: bytes):
    length = len(payload)
    header = bytearray([0x80 | opcode])
    if length < 126:
        header.append(length)
    elif length < 65536:
        header.append(126)
        header.extend(struct.pack(">H", length))
    else:
        header.append(127)
        header.extend(struct.pack(">Q", length))
    with lock:
        sock.sendall(bytes(header) + payload)


class RawWebSocket:
    """把一条已升级的 socket 包成异步 WebSocket 接口。

    ``pump()`` 在 HTTP 处理线程里跑：收帧、响应 ping、把消息放进队列。
    ``receive()/send_*()`` 在全局 asyncio 循环里被 await。
    """

    def __init__(self, sock, loop):
        self._sock = sock
        self._loop = loop
        self._incoming = asyncio.Queue(maxsize=MAX_INCOMING_MESSAGES)
        self._write_lock = threading.Lock()
        self._closed = False

    # ---------- HTTP 处理线程侧 ----------

    def pump(self):
        fragments = []
        total = 0
        try:
            while not self._closed:
                fin, opcode, payload = read_frame(self._sock)
                if opcode == OP_PING:
                    write_frame(self._sock, self._write_lock, OP_PONG, payload)
                    continue
                if opcode == OP_PONG:
                    continue
                if opcode == OP_CLOSE:
                    break
                if opcode in (OP_TEXT, OP_BINARY, OP_CONT):
                    total += len(payload)
                    # 分片也要有累计上限：单帧限制挡不住"很多个 ≤1MiB 的续帧"
                    if total > MAX_FRAME_BYTES:
                        raise ProtocolFailure("fragmented message exceeds the limit")
                    fragments.append((opcode, payload))
                    if not fin:
                        continue
                    opcode = fragments[0][0]
                    payload = b"".join(part[1] for part in fragments)
                    fragments = []
                    total = 0
                    if opcode == OP_TEXT:
                        self._post({"type": "websocket.receive", "text": payload.decode("utf-8", "replace")})
                    else:
                        self._post({"type": "websocket.receive", "bytes": payload})
        except (ConnectionError, OSError, ProtocolFailure):
            pass
        finally:
            self._post({"type": "websocket.disconnect", "code": 1000})
            self.shutdown()

    def _post(self, event):
        """从网络泵线程投递消息；队列满时施加背压，而不是无限堆内存。"""
        if self._closed:
            return
        future = None
        put = self._incoming.put(event)
        try:
            future = asyncio.run_coroutine_threadsafe(put, self._loop)
            future.result(timeout=INCOMING_POST_TIMEOUT)
        except Exception:
            if future is None:
                put.close()  # 事件循环已关闭，协程从未被调度
            else:
                future.cancel()
            self._closed = True

            def notify_disconnect():
                # 队列可能仍满：丢掉最老的一条（连接马上关闭），确保接收方能
                # 读到 disconnect 并退出，而不是在空等下一条消息。
                try:
                    self._incoming.get_nowait()
                except asyncio.QueueEmpty:
                    pass
                try:
                    self._incoming.put_nowait({"type": "websocket.disconnect", "code": 1008})
                except asyncio.QueueFull:
                    pass

            try:
                self._loop.call_soon_threadsafe(notify_disconnect)
                write_frame(self._sock, self._write_lock, OP_CLOSE, struct.pack(">H", 1008))
            except (ConnectionError, OSError, RuntimeError):
                pass
            self.shutdown()

    def shutdown(self):
        self._closed = True
        try:
            self._sock.close()
        except OSError:
            pass

    # ---------- asyncio 循环侧 ----------

    async def receive(self):
        return await self._incoming.get()

    async def send_text(self, data):
        if isinstance(data, str):
            payload = data.encode("utf-8")
        else:
            payload = bytes(data)
        await asyncio.to_thread(write_frame, self._sock, self._write_lock, OP_TEXT, payload)

    async def send_bytes(self, data):
        await asyncio.to_thread(write_frame, self._sock, self._write_lock, OP_BINARY, bytes(data))

    async def close(self, code=1000):
        if self._closed:
            return
        try:
            await asyncio.to_thread(
                write_frame, self._sock, self._write_lock, OP_CLOSE, struct.pack(">H", code)
            )
        except (ConnectionError, OSError):
            pass
        finally:
            self.shutdown()


def upgrade(handler):
    """在 BaseHTTPRequestHandler 上完成 WS 握手；成功返回裸 socket，失败回 400 并返回 None。"""
    key = handler.headers.get("Sec-WebSocket-Key")
    upgrade_header = (handler.headers.get("Upgrade") or "").lower()
    if not key or "websocket" not in upgrade_header:
        handler.send_error(400, "expected a websocket upgrade")
        return None
    handler.send_response(101)
    handler.send_header("Upgrade", "websocket")
    handler.send_header("Connection", "Upgrade")
    handler.send_header("Sec-WebSocket-Accept", accept_key(key))
    handler.end_headers()
    handler.wfile.flush()
    return handler.connection
