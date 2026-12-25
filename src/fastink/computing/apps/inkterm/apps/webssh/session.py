# -*- coding: utf-8 -*-
"""会话与连接分离（SPEC 第 5 到第 7 节）：SessionChannel、Subscriber、TerminalSession、SessionRegistry。

只依赖标准库和同目录的 protocol、history；不 import 项目里的 auth、configuration、models、database。
会话自己的状态只在主事件循环上修改，子线程通过 loop.call_soon_threadsafe 转交（SPEC 不变式 4）。
"""
import asyncio
import json
import sys
import time
import uuid
from collections import deque

from apps.webssh.history import HistoryBuffer, HistorySanitizer
from apps.webssh.inbound import (
    CLOSE_CODE_BUSY,
    CLOSE_CODE_NORMAL,
    DEFAULT_INBOUND_WAIT,
    DEFAULT_MAX_INBOUND_BYTES,
    DEFAULT_MAX_INBOUND_ITEMS,
    DEFAULT_MAX_SUBSCRIBERS,
    InboundStats,
)
from apps.webssh.protocol import (
    MAX_OUTPUT_FRAME_CHARS,
    PROTOCOL_VERSION,
    encode_control,
    encode_output,
    split_output,
    validate_client_message,
)

try:
    # 连接逻辑只捕获 starlette 的 WebSocketDisconnect，唤醒它时必须抛这一个类
    from starlette.websockets import WebSocketDisconnect
except ImportError:  # pragma: no cover - 系统 python 没装 starlette 时用同名替身，便于直接加载跑测试
    class WebSocketDisconnect(Exception):
        def __init__(self, code=1000, reason=None):
            super().__init__(code)
            self.code = code
            self.reason = reason or ""


MODE_NORMAL = "normal"
MODE_ADMIN = "admin"
MODES = (MODE_NORMAL, MODE_ADMIN)

STATUS_STARTING = "starting"
STATUS_RUNNING = "running"
STATUS_CLOSED = "closed"

# 连接逻辑里旧心跳任务每 5 秒发一次的文本，不进入会话
HEARTBEAT_TEXT = "pong"

DEFAULT_HISTORY_BYTES = 512 * 1024
DEFAULT_MAX_PENDING_CHARS = 2000000

# 入站队列里的关闭信号：连接逻辑下一次 receive_text 得到 WebSocketDisconnect
_CLOSE_REQUESTED = object()


def _dumps(payload):
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))


def _validate_size(cols, rows):
    """终端尺寸必须是 1 到 1000 的整数；规则与协议层的 resize 校验共用。"""
    validate_client_message({"v": PROTOCOL_VERSION, "t": "resize", "s": "size", "cols": cols, "rows": rows})


class SessionLimitError(Exception):
    """用户未关闭的会话数已达上限；sessions 是该用户现有会话的列表。"""

    def __init__(self, sessions):
        super().__init__("Too many terminal sessions")
        self.sessions = list(sessions)


class SessionClosedError(Exception):
    """会话已结束，不能再 attach。"""


class InboundLimitError(Exception):
    """会话入站队列已满，本次输入没有被接受（也不会重放）。"""


class InboundWaitTimeoutError(InboundLimitError):
    """等消费端腾出空间超时；只有触发等待的这条输入被拒绝。"""


class SubscriberLimitError(Exception):
    """会话的活跃订阅数已达上限；被拒绝的连接不会拿到 snapshot 或历史。"""

    def __init__(self, session_id):
        super().__init__("Too many subscribers for session %s" % session_id)
        self.session_id = session_id


class _ClientState:
    """starlette 的 WebSocket.client_state 的替身：连接逻辑只比较它的 value 是否大于 2。"""

    __slots__ = ("value",)

    def __init__(self, value):
        self.value = value


class SessionChannel:
    """连接逻辑眼里的"WebSocket"（SPEC 第 7 节）。

    只实现连接逻辑用到的成员：accept、send_text、receive_text、close、client_state.value。
    """

    def __init__(self, session):
        self._session = session

    async def accept(self):
        """什么都不做：会话不依赖真正的握手。"""

    async def send_text(self, data):
        """把 data 送进会话的输出管线（心跳 pong 在管线入口被丢弃）；在子线程上调用时转交主事件循环。"""
        if isinstance(data, (bytes, bytearray, memoryview)):
            data = bytes(data).decode("utf-8", "replace")
        elif not isinstance(data, str):
            data = str(data)
        self._session.publish(data)

    async def receive_text(self):
        """取一条连接逻辑用的消息并返回其 JSON 文本；会话被请求关闭时抛 WebSocketDisconnect。"""
        return await self._session._next_inbound()

    async def close(self, code=CLOSE_CODE_NORMAL):
        """请求关闭会话。"""
        self._session.request_close()

    def end_session(self):
        """连接逻辑（工人线程）交回主循环的结束请求：只能在主事件循环上调用。

        与 close() 不同，这是同步方法，给工人线程用 loop.call_soon_threadsafe 转交，
        既不等待主循环清理自己，也不需要工人线程直接碰会话状态。
        """
        self._session.request_close()

    @property
    def client_state(self):
        """会话已结束或已被请求关闭时 value 为 3，否则为 1。"""
        return _ClientState(3 if self._session.status == STATUS_CLOSED else 1)


class Subscriber:
    """一条 attach 到某个会话上的连接（SPEC 第 2 节）。

    send_text(str)、send_bytes(bytes)、close(code) 是路由层给的 async 回调。入队方法是同步的，
    只在主事件循环上调用；run() 是发送协程，由路由层用 create_task 跑起来，
    这样同一条连接上永远只有一个发送者，帧的顺序就是入队的顺序。
    """

    def __init__(self, send_text, send_bytes, close, max_pending_chars=DEFAULT_MAX_PENDING_CHARS):
        self._send_text_callback = send_text
        self._send_bytes_callback = send_bytes
        self._close_callback = close
        self.max_pending_chars = max_pending_chars
        self._queue = asyncio.Queue()  # 每项是 ("text", str)、("bytes", bytes) 或 ("close", code)
        self._pending_chars = 0        # 已入队但还没发完的字符数（含正在发送的那一帧）
        self._closed = False
        self._close_code = None        # 待发量超限后要用的关闭码；None 表示没有超限
        self._inflight = None          # 正在进行的发送任务

    @property
    def closed(self):
        return self._closed

    @property
    def pending_chars(self):
        return self._pending_chars

    def send_control(self, message):
        """入队一条控制帧。"""
        self._enqueue("text", encode_control(message))

    def send_output(self, text):
        """入队一段输出（调用方保证不超过单帧上限）。"""
        self._enqueue("bytes", encode_output(text))

    def close(self, code=CLOSE_CODE_NORMAL):
        """入队一条关闭指令：排在它前面的帧发完后以 code 关闭这条连接。"""
        if self._closed or self._close_code is not None:
            return
        self._queue.put_nowait(("close", code))

    def _enqueue(self, kind, payload):
        if self._closed or self._close_code is not None:
            return
        self._pending_chars += len(payload)
        self._queue.put_nowait((kind, payload))
        if self._pending_chars > self.max_pending_chars:
            self._abort(CLOSE_CODE_BUSY)

    def _drop_queued(self):
        while True:
            try:
                self._queue.get_nowait()
            except asyncio.QueueEmpty:
                break
        self._pending_chars = 0

    def _abort(self, code):
        """待发量超限：丢掉还没发的帧，取消正在进行的发送，然后以 code 关闭这条连接。"""
        self._close_code = code
        self._drop_queued()
        if self._inflight is not None:
            self._inflight.cancel()
        self._queue.put_nowait(("close", code))

    async def _close_with(self, code):
        try:
            await self._close_callback(code)
        except Exception:
            pass  # 这条连接已经关掉了

    async def run(self):
        """按入队顺序把帧交给发送回调，直到收到关闭指令或连接发不出去为止。"""
        loop = asyncio.get_running_loop()
        try:
            while True:
                kind, payload = await self._queue.get()
                if kind == "close":
                    await self._close_with(payload)
                    return
                sender = self._send_text_callback if kind == "text" else self._send_bytes_callback
                # 每一帧单独起任务：发送卡住时，超限处理才能取消它
                task = loop.create_task(sender(payload))
                self._inflight = task
                try:
                    await task
                except asyncio.CancelledError:
                    if self._close_code is None:
                        task.cancel()  # run() 自己被取消：把卡住的发送一并取消再向上传
                        raise
                except Exception:
                    return  # 这条连接已经发不出去了
                finally:
                    self._inflight = None
                self._pending_chars = max(0, self._pending_chars - len(payload))
                if self._close_code is not None:
                    await self._close_with(self._close_code)
                    return
        finally:
            self._closed = True
            self._drop_queued()


class TerminalSession:
    """一次登录从开始到结束的全过程（SPEC 第 5 节）。由连接逻辑驱动，不绑定任何一条连接。

    必须在运行着的事件循环上创建：输出管线、攒批定时器和连接逻辑都跑在这个循环上。
    """

    def __init__(self, manager, uid, username, mode, cols, rows, *, session_id=None,
                 batch_window=0.012, max_history_bytes=DEFAULT_HISTORY_BYTES, clock=time.monotonic,
                 max_inbound_items=DEFAULT_MAX_INBOUND_ITEMS,
                 max_inbound_bytes=DEFAULT_MAX_INBOUND_BYTES,
                 inbound_wait=DEFAULT_INBOUND_WAIT,
                 max_subscribers=DEFAULT_MAX_SUBSCRIBERS):
        if mode not in MODES:
            raise ValueError("未知的终端模式: %r" % (mode,))
        _validate_size(cols, rows)
        self._manager = manager
        self.id = session_id or str(uuid.uuid4())
        self.uid = uid
        self.username = username
        self.mode = mode
        self.cols = cols
        self.rows = rows
        self.status = STATUS_STARTING
        self.created_at = int(time.time())
        self.batch_window = batch_window
        self.error = None            # 连接逻辑意外抛出的异常
        self.idle_since = clock()    # 没有订阅者的起始时刻；有订阅者时为 None
        self._clock = clock
        self._registry = None        # 由 SessionRegistry 登记
        self._loop = asyncio.get_running_loop()
        self._channel = SessionChannel(self)
        self._inbox = asyncio.Queue()  # 交给连接逻辑的 JSON 文本
        self._task = None            # 连接逻辑的任务
        self._subscribers = []
        self._sanitizer = HistorySanitizer()
        self._history = HistoryBuffer(max_history_bytes)
        self._pending = []           # 窗口内攒着的输出
        self._pending_chars = 0
        self._timer = None           # 窗口到期的定时器；None 表示当前是静默状态
        # 入站容量：条数与“存储的序列化字符串”的 sys.getsizeof 估算字节数一起约束。
        # 字节数是 retained 估算（含 Python 字符串对象开销），不是协议字节，更不是进程 RSS。
        self.max_inbound_items = int(max_inbound_items)
        self.max_inbound_bytes = int(max_inbound_bytes)
        self.inbound_wait = float(inbound_wait)
        self.max_subscribers = int(max_subscribers)
        self.inbound_stats = InboundStats(self.id, mode, clock=clock)
        # “代际”空间通知：消费/关闭时 set 旧事件再换一个新的；等待者只捕获、不清除共享事件。
        # 这样另一个更大的等待者不会把已被唤醒者的通知抹掉。
        self._inbound_space = asyncio.Event()
        self._inbound_enqueued_at = deque()   # 与 _inbox 中的真实消息一一对应的入队时刻

    @property
    def channel(self):
        """交给连接逻辑当"WebSocket"用的对象。"""
        return self._channel

    @property
    def task(self):
        """连接逻辑的任务；还没启动时为 None。"""
        return self._task

    def summary(self):
        """GET 列表与超限响应里的一项。"""
        return {"session_id": self.id, "status": self.status, "mode": self.mode, "created_at": self.created_at}

    # ---------- 启动与结束 ----------

    def start(self, password):
        """在主事件循环上启动连接逻辑；返回它的任务。

        旧协议里客户端一连上就发 {"operate": "connect"}，连接逻辑收到它才登录；新协议没有这条消息，
        所以由这里替客户端把首条 connect（带初始尺寸）放进入站队列。
        """
        if self._task is not None:
            return self._task
        self._enqueue_inbound(_dumps({"operate": "connect", "cols": self.cols, "rows": self.rows}), "connect")
        self._task = self._loop.create_task(self._run_connection_logic(password))
        return self._task

    async def _run_connection_logic(self, password):
        try:
            await self._manager.handle_websocket(
                self._channel, self.uid, self.username, password, use_admin_host=(self.mode == MODE_ADMIN)
            )
        except asyncio.CancelledError:
            raise
        except WebSocketDisconnect:
            pass  # 会话被请求关闭：连接逻辑从 receive_text 醒来后退出，属于正常结束
        except Exception as error:
            self.error = error
            print(f"[Session] connection logic error: {type(error).__name__}")
        finally:
            # 连接逻辑自己结束（ssh 退出、认证失败到底等）：它的 finally 已经清理过 SSH 进程
            self._close()

    def request_close(self):
        """请求关闭会话（DELETE、登出、空闲清扫、连接逻辑调用 channel.close 都走这里）。"""
        self._close()

    def _close(self):
        """结束会话（SPEC 5.5）：置状态，通知订阅者并以 1000 关闭它们的连接，移出登记表，
        唤醒并清理连接逻辑。幂等。"""
        if self.status == STATUS_CLOSED:
            return
        self.status = STATUS_CLOSED
        self.idle_since = None
        self._flush_batch()  # 还没发出的攒批先发给订阅者（它们已经在历史里）
        subscribers, self._subscribers = self._subscribers, []
        status_frame = {"v": PROTOCOL_VERSION, "t": "status", "s": self.id, "status": STATUS_CLOSED}
        for subscriber in subscribers:
            subscriber.send_control(status_frame)
            subscriber.close(CLOSE_CODE_NORMAL)
        if self._registry is not None:
            self._registry._forget(self)
        # 先摘除连接逻辑的进程登记（主循环只做这一步，进程由拥有它的 worker 收尾），
        # 再唤醒阻塞在 receive_text 上的连接逻辑：丢掉还没处理的输入，只留关闭信号。
        self._cleanup_connection()
        oldest_pending_ms = 0
        if self._inbound_enqueued_at:
            oldest_pending_ms = int(round(max(0.0, self._clock() - self._inbound_enqueued_at[0]) * 1000))
        self._drain_inbox()
        # 队列满时等待空间的生产者也要放行：它们醒来后看到已关闭，抛出 SessionClosedError
        self._notify_inbound_space()
        # 关闭优先：先放关闭信号，再做日志摘要（日志万一出错也不挡住收尾）
        self._inbox.put_nowait(_CLOSE_REQUESTED)
        self.inbound_stats.log_closed(oldest_pending_ms=oldest_pending_ms)

    def _drain_inbox(self):
        while True:
            try:
                self._inbox.get_nowait()
            except asyncio.QueueEmpty:
                break
        self._inbound_enqueued_at.clear()

    def _connection_key(self):
        """manager.active_sessions 里 "websocket" 是本会话 channel 的那一项的 key；没有返回 None。

        key 是连接逻辑在 handle_websocket 内部生成的，会话层拿不到，只能这样反查。
        """
        sessions = getattr(self._manager, "active_sessions", None)
        if not sessions:
            return None
        # 先在锁里找到 key，出了锁再调用 _cleanup_session：它可能要 join 子线程，不能拿着锁等
        with self._manager._sessions_lock:
            for key, data in sessions.items():
                if data.get("websocket") is self._channel:
                    return key
        return None

    def _cleanup_connection(self):
        """调用连接逻辑的同步清理入口摘除进程登记；它是幂等的，之后连接逻辑自己的 finally 还会再调一次。

        真实的 manager 在这里只摘登记并标记 closing，不在主循环上 kill/poll/join；进程、pty
        与工人线程由连接逻辑所属的线程收尾。
        """
        key = self._connection_key()
        if key is None:
            return
        try:
            self._manager._cleanup_session(key)
        except Exception as error:
            print(f"[Session] cleanup connection failed for {self.id}: {type(error).__name__}")

    # ---------- 入站容量 ----------

    def _inbound_room_for(self, byte_size):
        return (self.inbound_stats.inbound_items + 1 <= self.max_inbound_items
                and self.inbound_stats.inbound_bytes + max(0, int(byte_size)) <= self.max_inbound_bytes)

    def _notify_inbound_space(self):
        """消费/关闭后唤醒等待者：set 当前代事件，再换一代，绝不清除已发出的通知。

        会话的正常关闭在主事件循环上；登出/清扫等同步入口也可能从别的线程调进来，
        这时把通知转交给会话自己的循环，避免在无事件循环的线程里创建 asyncio.Event。
        """
        try:
            on_loop = asyncio.get_running_loop() is self._loop
        except RuntimeError:
            on_loop = False
        if not on_loop:
            self._loop.call_soon_threadsafe(self._notify_inbound_space)
            return
        event, self._inbound_space = self._inbound_space, asyncio.Event()
        event.set()

    def _accept_inbound(self, payload, kind, size):
        self._inbox.put_nowait(payload)
        self._inbound_enqueued_at.append(self._clock())
        self.inbound_stats.note_enqueued(kind, size)

    def _enqueue_inbound(self, payload, kind):
        """把一条已序列化的消息放进队列；放不下时抛 InboundLimitError。"""
        size = sys.getsizeof(payload)
        if not self._inbound_room_for(size):
            self.inbound_stats.note_reject(kind)
            raise InboundLimitError("inbound queue is full")
        self._accept_inbound(payload, kind, size)

    async def _enqueue_inbound_waiting(self, payload, kind, timeout=None):
        """队列满时最多等 inbound_wait 秒；期间腾出空间就接收，否则只拒绝这一条输入。"""
        if self.status == STATUS_CLOSED:
            return False
        size = sys.getsizeof(payload)
        if self._inbound_room_for(size):
            self._accept_inbound(payload, kind, size)
            return True
        loop = asyncio.get_running_loop()
        wait_seconds = self.inbound_wait if timeout is None else float(timeout)
        deadline = loop.time() + wait_seconds
        started = self._clock()
        while True:
            if self.status == STATUS_CLOSED:
                raise SessionClosedError(self.id)
            remaining = deadline - loop.time()
            if remaining <= 0:
                self.inbound_stats.note_wait(self._clock() - started)
                self.inbound_stats.note_reject(kind, "input_busy")
                raise InboundWaitTimeoutError("inbound queue stayed full")
            if self._inbound_room_for(size):
                break
            # 捕获当前代事件再等待；不清除它，避免另一个等待者的 clear 吞掉这次腾位通知
            event = self._inbound_space
            try:
                await asyncio.wait_for(event.wait(), remaining)
            except asyncio.TimeoutError:
                pass
        self.inbound_stats.note_wait(self._clock() - started)
        self.inbound_stats.note_waited()
        self._accept_inbound(payload, kind, size)
        return True

    # ---------- 连接逻辑的入口（channel 调用） ----------

    async def _next_inbound(self):
        if self.status == STATUS_CLOSED:
            raise WebSocketDisconnect(CLOSE_CODE_NORMAL)
        item = await self._inbox.get()
        if item is _CLOSE_REQUESTED:
            raise WebSocketDisconnect(CLOSE_CODE_NORMAL)
        enqueued_at = self._inbound_enqueued_at.popleft() if self._inbound_enqueued_at else None
        residence = None if enqueued_at is None else max(0.0, self._clock() - enqueued_at)
        self.inbound_stats.note_dequeued(sys.getsizeof(item), residence)
        # 每取出一条就通知一次当前代：等待者醒来后自行重判容量，没腾够的继续等下一代
        self._notify_inbound_space()
        return item

    def submit(self, message):
        """把一条已校验的客户端消息交给连接逻辑（SPEC 第 7 节的包装规则，同步版本）。"""
        kind = message.get("t")
        if kind == "write":
            if self.status != STATUS_CLOSED:
                self.inbound_stats.note_write(len(message["d"]))
                self._enqueue_inbound(_dumps({"operate": "command", "command": message["d"]}), "write")
        elif kind == "resize":
            self.resize(message["cols"], message["rows"], source="ws")
        else:
            raise ValueError("不能交给连接逻辑的消息类型: %r" % (kind,))

    async def submit_async(self, message, timeout=None):
        """路由层用的版本：队列满时短暂等待，超时抛 InboundWaitTimeoutError。"""
        kind = message.get("t")
        if kind == "write":
            if self.status == STATUS_CLOSED:
                return False
            self.inbound_stats.note_write(len(message["d"]))
            payload = _dumps({"operate": "command", "command": message["d"]})
            return await self._enqueue_inbound_waiting(payload, "write", timeout)
        if kind == "resize":
            _validate_size(message["cols"], message["rows"])
            if self.status == STATUS_CLOSED:
                return False
            payload = _dumps({"operate": "terminal_config", "cols": message["cols"], "rows": message["rows"]})
            accepted = await self._enqueue_inbound_waiting(payload, "resize_ws", timeout)
            if accepted:
                self.cols, self.rows = message["cols"], message["rows"]
            return accepted
        raise ValueError("不能交给连接逻辑的消息类型: %r" % (kind,))

    def resize(self, cols, rows, source="ws"):
        """改终端尺寸：记下新尺寸，并按 terminal_config 交给连接逻辑。

        REST 续接走 source="rest"，与 WS resize 共用同一份入站预算；放不下时不改尺寸。
        """
        _validate_size(cols, rows)
        kind = "resize_rest" if source == "rest" else "resize_ws"
        if self.status == STATUS_CLOSED:
            self.cols, self.rows = cols, rows
            return
        payload = _dumps({"operate": "terminal_config", "cols": cols, "rows": rows})
        self._enqueue_inbound(payload, kind)
        self.cols, self.rows = cols, rows

    # ---------- 输出管线（SPEC 第 6 节） ----------

    def publish(self, text):
        """连接逻辑每发出一段文本就调用一次：进历史、攒批、扇出。

        只能在主事件循环上调用；从别的线程调用时用 call_soon_threadsafe 转交过来。
        """
        try:
            on_loop = asyncio.get_running_loop() is self._loop
        except RuntimeError:
            on_loop = False
        if not on_loop:
            self._loop.call_soon_threadsafe(self.publish, text)
            return
        if self.status == STATUS_CLOSED:
            return
        if text == HEARTBEAT_TEXT:
            return
        if text and self.status == STATUS_STARTING:
            self.status = STATUS_RUNNING
        self._history.append(self._sanitizer.feed(text))
        self._batch(text)

    def _batch(self, text):
        if self._timer is None:
            # 静默之后的第一段：立即发出，并开一个合并窗口
            self._fan_out(text)
            self._timer = self._loop.call_later(self.batch_window, self._flush_batch)
            return
        self._pending.append(text)
        self._pending_chars += len(text)
        if self._pending_chars >= MAX_OUTPUT_FRAME_CHARS:
            self._flush_batch()  # 窗口内攒够一帧的上限就立即发出

    def _flush_batch(self):
        """把窗口内攒着的输出合并发出；之后回到静默状态。attach 和会话结束时也会先调用它。"""
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None
        pending, self._pending = self._pending, []
        self._pending_chars = 0
        if pending:
            self._fan_out("".join(pending))

    def _fan_out(self, text):
        """发给当前所有订阅者：发的是未净化的原文，每帧不超过单帧上限。"""
        for frame in split_output(text):
            for subscriber in self._subscribers[:]:
                subscriber.send_output(frame)
                if subscriber.closed:
                    self.detach(subscriber)

    # ---------- 订阅 ----------

    def attach(self, subscriber):
        """开始向 subscriber 推送输出，返回 snapshot 的字段字典。

        整个过程是同步的，所以在同一个事件循环步内完成（SPEC 4.3）：先把攒着没发的输出冲刷掉，
        再入队 snapshot 和全部历史输出帧，最后才登记为订阅者。
        活跃订阅数达到会话上限时抛 SubscriberLimitError：此时什么都还没发给它。
        """
        if self.status == STATUS_CLOSED:
            raise SessionClosedError(self.id)
        if subscriber not in self._subscribers and len(self._subscribers) >= self.max_subscribers:
            self.inbound_stats.note_subscriber_reject()
            raise SubscriberLimitError(self.id)
        self._flush_batch()
        frames = split_output(self._history.text())
        snapshot = {
            "v": PROTOCOL_VERSION,
            "t": "snapshot",
            "s": self.id,
            "status": self.status,
            "cols": self.cols,
            "rows": self.rows,
            "history_bytes": self._history.byte_length,
            "history_frames": len(frames),
        }
        subscriber.send_control(snapshot)
        for frame in frames:
            subscriber.send_output(frame)
        if subscriber not in self._subscribers:
            self._subscribers.append(subscriber)
        self.idle_since = None
        self.inbound_stats.note_attach(len(frames))
        return snapshot

    def can_attach(self, subscriber):
        """在真正 attach 之前判断订阅名额；与 attach 之间不能有 await。"""
        return subscriber in self._subscribers or len(self._subscribers) < self.max_subscribers

    def detach(self, subscriber):
        """停止向 subscriber 推送；会话继续运行。"""
        if subscriber in self._subscribers:
            self._subscribers.remove(subscriber)
        if not self._subscribers and self.status != STATUS_CLOSED:
            self.idle_since = self._clock()


class SessionRegistry:
    """按用户登记终端会话；会话数上限、空闲清扫都在这里。"""

    def __init__(self, manager, *, idle_timeout=900.0, max_per_user=4, sweep_interval=60.0,
                 clock=time.monotonic,
                 max_inbound_items=DEFAULT_MAX_INBOUND_ITEMS,
                 max_inbound_bytes=DEFAULT_MAX_INBOUND_BYTES,
                 inbound_wait=DEFAULT_INBOUND_WAIT,
                 max_subscribers=DEFAULT_MAX_SUBSCRIBERS):
        self._manager = manager
        self.idle_timeout = idle_timeout
        self.max_per_user = max_per_user
        self.sweep_interval = sweep_interval
        self._clock = clock
        self.max_inbound_items = max_inbound_items
        self.max_inbound_bytes = max_inbound_bytes
        self.inbound_wait = inbound_wait
        self.max_subscribers = max_subscribers
        self._sessions = {}  # session_id -> TerminalSession，保持创建顺序
        self._sweep_loop = None
        self._sweep_handle = None

    def create(self, uid, username, password, mode, cols, rows, resume_id=None):
        """创建会话，或者复用 resume_id 指向的那个；返回 (session, reused)。

        复用的条件（SPEC 3.1）：该会话存在、属于当前用户、尚未关闭、mode 相同；复用时按请求的尺寸 resize。
        否则新建；当前用户的未关闭会话数已达上限时抛 SessionLimitError。
        """
        if resume_id:
            existing = self._sessions.get(resume_id)
            if (existing is not None and existing.uid == uid
                    and existing.status != STATUS_CLOSED and existing.mode == mode):
                existing.resize(cols, rows, source="rest")
                return existing, True
        sessions = self.list(uid)
        if len(sessions) >= self.max_per_user:
            raise SessionLimitError(sessions)
        session = TerminalSession(self._manager, uid, username, mode, cols, rows, clock=self._clock,
                                  max_inbound_items=self.max_inbound_items,
                                  max_inbound_bytes=self.max_inbound_bytes,
                                  inbound_wait=self.inbound_wait,
                                  max_subscribers=self.max_subscribers)
        session._registry = self
        self._sessions[session.id] = session
        try:
            session.start(password)
        except Exception:
            # 启动消息放不下（预算被注入得比 connect 还小）：不要留下半启动的登记
            self._sessions.pop(session.id, None)
            raise
        return session, False

    def get(self, session_id, uid):
        """取当前用户的会话；找不到或不属于该用户时抛 KeyError（不区分这两种情况）。"""
        session = self._sessions.get(session_id)
        if session is None or session.uid != uid:
            raise KeyError(session_id)
        return session

    def find(self, session_id):
        """按会话号取会话，不看属于谁；没有返回 None。路由层用它区分 SESSION_NOT_FOUND 与 FORBIDDEN。"""
        return self._sessions.get(session_id)

    def list(self, uid):
        """当前用户的未关闭会话，按创建顺序。"""
        return [session for session in self._sessions.values() if session.uid == uid]

    def close(self, session_id, uid):
        """关闭当前用户的某个会话；会话不存在或不属于该用户时返回 False。"""
        try:
            session = self.get(session_id, uid)
        except KeyError:
            return False
        session.request_close()
        return True

    def close_user(self, uid):
        """关闭该用户的全部会话（登出时调用），返回关闭的个数。"""
        sessions = self.list(uid)
        for session in sessions:
            session.request_close()
        return len(sessions)

    def sweep(self, now=None):
        """关闭连续空闲超过 idle_timeout 且没有订阅者的会话，返回关闭的个数。"""
        now = self._clock() if now is None else now
        victims = [session for session in self._sessions.values()
                   if session.idle_since is not None and now - session.idle_since >= self.idle_timeout]
        for session in victims:
            session.request_close()
        return len(victims)

    def ensure_sweeping(self):
        """第一次调用时在当前事件循环上起一个周期任务（loop.call_later）；重复调用无副作用。"""
        loop = asyncio.get_running_loop()
        if self._sweep_handle is not None:
            if loop is self._sweep_loop:
                return
            self._sweep_handle.cancel()  # 事件循环换了：改到当前的循环上
        self._sweep_loop = loop
        self._schedule_sweep()

    def _schedule_sweep(self):
        self._sweep_handle = self._sweep_loop.call_later(self.sweep_interval, self._on_sweep_timer)

    def _on_sweep_timer(self):
        self._sweep_handle = None
        try:
            self.sweep()
        except Exception as error:
            print(f"[Session] sweep failed: {type(error).__name__}")
        self._schedule_sweep()

    def stop_sweeping(self):
        """停掉周期清扫（事件循环关闭之前调用）。"""
        if self._sweep_handle is not None:
            self._sweep_handle.cancel()
        self._sweep_handle = None
        self._sweep_loop = None

    def _forget(self, session):
        """会话结束时把自己移出登记表。"""
        self._sessions.pop(session.id, None)
