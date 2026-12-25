"""WebSocket 网络泵的入站背压与溢出关闭契约。"""

import asyncio
import struct
import threading

from fastink.computing.apps.inkterm import wsproto


class _Socket:
    def __init__(self):
        self.sent = bytearray()
        self.closed = False

    def sendall(self, data):
        self.sent.extend(data)

    def close(self):
        self.closed = True


def test_incoming_queue_is_bounded_and_overflow_closes_1008(monkeypatch):
    loop = asyncio.new_event_loop()
    thread = threading.Thread(target=loop.run_forever, daemon=True)
    thread.start()
    try:
        sock = _Socket()
        raw = wsproto.RawWebSocket(sock, loop)
        monkeypatch.setattr(wsproto, "INCOMING_POST_TIMEOUT", 0.05)

        for index in range(wsproto.MAX_INCOMING_MESSAGES):
            raw._post({"type": "websocket.receive", "text": str(index)})
        assert raw._incoming.maxsize == wsproto.MAX_INCOMING_MESSAGES
        assert raw._incoming.qsize() == wsproto.MAX_INCOMING_MESSAGES
        assert not raw._closed

        # 没有消费者时下一条不能无限排队：背压超时后关闭 socket，并发 1008。
        raw._post({"type": "websocket.receive", "text": "overflow"})
        assert raw._closed
        assert sock.closed
        assert sock.sent[:2] == b"\x88\x02"
        assert struct.unpack(">H", sock.sent[2:4])[0] == 1008
        assert raw._incoming.qsize() <= wsproto.MAX_INCOMING_MESSAGES
    finally:
        # 让溢出路径取消的 Queue.put 任务真正跑完取消回调，再关闭测试循环。
        async def settle_cancellations():
            await asyncio.sleep(0)
            await asyncio.sleep(0)

        asyncio.run_coroutine_threadsafe(settle_cancellations(), loop).result(timeout=2)
        loop.call_soon_threadsafe(loop.stop)
        thread.join(timeout=5)
        loop.close()
