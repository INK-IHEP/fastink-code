# -*- coding: utf-8 -*-
"""入站预算、统计与日志（MR !74）。

只依赖标准库，不 import 项目里的 auth、configuration、models、database，也不碰 SSH/PTY 控制流。
这里的东西只回答三个问题：这条输入还放不放得下、等待了多久、以及日志里该记哪些描述现象的数字。

日志走项目既有的 stdlib logging → InterceptHandler → Loguru 桥接；桥接只转 record.getMessage()，
所以可见字段全部拼在消息里，用固定事件名和 key=value。消息里只放统计值、固定原因和会话号，
不放命令、输入、输出、账号、地址或异常原文。
"""
import logging
import math
import time
from collections import OrderedDict

logger = logging.getLogger(__name__)
# 显式设成 INFO：生产里根 logger 的级别可能是 WARNING，但桥接挂在根 handler 上；
# 这里抬高模块 logger 的级别，INFO 级摘要才能走到 InterceptHandler。
logger.setLevel(logging.INFO)

# 应用层文本消息的绝对上限：1 MiB（UTF-8 字节）。在 decode_control/json.loads 之前判断。
MAX_INBOUND_MESSAGE_BYTES = 1024 * 1024
# 每次切一块做 UTF-8 编码：避免为超大字符串再分配一整份字节副本
_UTF8_CHUNK_CHARS = 65536

# 每个会话的入站容量。条数上限约束容器开销，字节上限约束实际排队体积。
DEFAULT_MAX_INBOUND_ITEMS = 2048
DEFAULT_MAX_INBOUND_BYTES = 8 * 1024 * 1024
# 队列满时 WS 端最多为消费端等这么久；期间腾出空间就继续接收
DEFAULT_INBOUND_WAIT = 3.0
# 每个会话同时允许的订阅连接数（跨连接计数）
DEFAULT_MAX_SUBSCRIBERS = 16

# 日志阈值远低于硬限制：跨过任一条件就记一次拥塞开始，恢复后再记一次摘要
CONGESTION_ITEM_THRESHOLD = 256
CONGESTION_BYTE_THRESHOLD = 1024 * 1024
CONGESTION_WAIT_SECONDS = 1.0
CONGESTION_SUMMARY_INTERVAL = 5.0
# 每次拥塞/慢出队日志至少带一段有界近端窗口；窗口只用计数推进，不另起定时任务
RECENT_WINDOW_SECONDS = 5.0
# 入队到取出的驻留超过这个值就记一次 slow_dequeue（仍受 5 秒节流）
SLOW_RESIDENCE_SECONDS = 1.0

# write 的大小分桶：只记桶名计数，不记每帧精确长度
WRITE_SMALL_MAX_CHARS = 64
WRITE_MEDIUM_MAX_CHARS = 4096

CLOSE_CODE_NORMAL = 1000
# 握手失败、会话不存在或无权访问
CLOSE_CODE_POLICY = 1008
CLOSE_CODE_TOO_LARGE = 1009
CLOSE_CODE_INTERNAL = 1011
CLOSE_CODE_BUSY = 1013


def measure_utf8(text, limit=MAX_INBOUND_MESSAGE_BYTES):
    """返回 (UTF-8 字节数, 是否超过 limit)。

    字符数已经超过 limit 时直接判定超限：每个字符至少占 1 字节，不必再编码。
    ASCII 走 len()；其它文本按块编码，超限就提前结束，额外内存不超过一块。
    """
    if len(text) > limit:
        return limit + 1, True
    if text.isascii():
        return len(text), False
    total = 0
    for start in range(0, len(text), _UTF8_CHUNK_CHARS):
        total += len(text[start:start + _UTF8_CHUNK_CHARS].encode("utf-8", "surrogatepass"))
        if total > limit:
            return limit + 1, True
    return total, False


def _format(event, fields):
    """拼成 `event=<name> key=value ...`；调用方保证值里没有空格或换行。"""
    parts = ["event=%s" % event]
    for key, value in fields:
        parts.append("%s=%s" % (key, value))
    return " ".join(parts)


class TokenBucket:
    """单调时钟补充的令牌桶。take() 返回 0 表示放行，否则是建议的重试毫秒数。"""

    def __init__(self, rate, burst, clock=time.monotonic):
        if rate <= 0:
            raise ValueError("rate 必须为正")
        self.rate = float(rate)
        self.burst = float(burst)
        self._clock = clock
        self._tokens = float(burst)
        self._updated = clock()

    def take(self, amount=1.0):
        amount = float(amount)
        now = self._clock()
        elapsed = now - self._updated
        if elapsed > 0:
            self._tokens = min(self.burst, self._tokens + elapsed * self.rate)
        self._updated = now
        if self._tokens >= amount:
            self._tokens -= amount
            return 0
        missing = amount - self._tokens
        return max(1, int(math.ceil(missing / self.rate * 1000.0)))


class ConnectionGuard:
    """一条 WS 连接的轻量预算：消息条数、UTF-8 字节速率、attach 频率。

    消息条数与字节预算在 decode_control 之前扣，因此也覆盖无效消息的解析成本。
    """

    def __init__(self, *, messages_per_second=512.0, message_burst=1024.0,
                 bytes_per_second=8 * 1024 * 1024, byte_burst=16 * 1024 * 1024,
                 attach_per_second=8.0, attach_burst=16.0, clock=time.monotonic):
        self._messages = TokenBucket(messages_per_second, message_burst, clock=clock)
        self._bytes = TokenBucket(bytes_per_second, byte_burst, clock=clock)
        self._attach = TokenBucket(attach_per_second, attach_burst, clock=clock)

    def charge_message(self, byte_size):
        """扣一条消息；返回 (原因或 None, 重试毫秒数)。"""
        retry = self._messages.take(1)
        if retry:
            return "messages", retry
        retry = self._bytes.take(max(0, byte_size))
        if retry:
            return "bytes", retry
        return None, 0

    def charge_attach(self):
        retry = self._attach.take(1)
        return ("attach", retry) if retry else (None, 0)


class HistoryBudget:
    """跨连接的真实 attach / 历史回放预算，按账号分桶（不是全站限流）。

    这样断开重连不能绕开频率限制；表有上限，账号再多也不会无限增长。
    """

    def __init__(self, rate=4.0, burst=24.0, max_accounts=1024, clock=time.monotonic):
        self.rate = float(rate)
        self.burst = float(burst)
        self.max_accounts = int(max_accounts)
        self._clock = clock
        self._buckets = OrderedDict()

    def take(self, account):
        bucket = self._buckets.get(account)
        if bucket is None:
            if len(self._buckets) >= self.max_accounts:
                self._buckets.popitem(last=False)
            bucket = TokenBucket(self.rate, self.burst, clock=self._clock)
            self._buckets[account] = bucket
        else:
            self._buckets.move_to_end(account)
        retry = bucket.take(1)
        return retry == 0, retry

    def __len__(self):
        return len(self._buckets)


class EventGate:
    """同一 key 在 interval 秒内只放行一次；再次放行时带回被压掉的次数。

    路由层用它节流连接级拒绝日志，所以节流状态跨 socket 共享。
    """

    def __init__(self, interval=5.0, clock=time.monotonic):
        self.interval = float(interval)
        self._clock = clock
        self._last = {}
        self._suppressed = {}

    def take(self, key):
        now = self._clock()
        suppressed = self._suppressed.pop(key, 0)
        last = self._last.get(key)
        if last is not None and now - last < self.interval:
            self._suppressed[key] = suppressed + 1
            return False, 0
        if len(self._last) >= 64 and key not in self._last:
            # 键来自固定原因集合；仍然给一个上限，防止将来误用用户输入当 key
            self._last.clear()
        self._last[key] = now
        return True, suppressed


class InboundProtection:
    """一个应用实例的入站保护：每条连接的新预算 + 共享的历史预算与拒绝日志节流。"""

    def __init__(self, *, clock=time.monotonic, guard_options=None,
                 history_rate=4.0, history_burst=24.0, history_max_accounts=1024,
                 throttle_interval=5.0):
        self._clock = clock
        self._guard_options = dict(guard_options or {})
        self.history = HistoryBudget(history_rate, history_burst, history_max_accounts, clock=clock)
        self._reject_gate = EventGate(throttle_interval, clock=clock)

    def new_connection(self):
        return ConnectionGuard(clock=self._clock, **self._guard_options)

    def take_history(self, account):
        return self.history.take(account)

    def reject(self, reason, *, close_code=CLOSE_CODE_BUSY, sid=None, mode=None,
               retry_after_ms=0, limit_bytes=None):
        """连接级拒绝：固定原因 + 数值，不放 payload；重复告警跨连接节流。"""
        allowed, suppressed = self._reject_gate.take(reason)
        if not allowed:
            return False
        fields = [
            ("source", "ws"),
            ("reason", reason),
            ("close_code", close_code),
            ("retry_after_ms", int(retry_after_ms)),
            ("suppressed", suppressed),
        ]
        if sid is not None:
            fields.append(("sid", sid))
        if mode is not None:
            fields.append(("mode", mode))
        if limit_bytes is not None:
            fields.append(("limit_bytes", int(limit_bytes)))
        logger.warning(_format("reject", fields))
        return True


class InboundStats:
    """一个会话的入站统计：有界近端窗口 + 生命周期计数，没有逐条样本。

    近端窗口用 1 秒一个的固定小桶拼成（默认 5 秒），只在计数时推进，不另起定时任务。
    ``window_*`` 字段是这段窗口里的增量；``wait_ms_*`` 是生产者等容量，``resident_ms_*``
    是消息从入队到被连接逻辑取出的驻留时间，两者不可混用。
    """

    WINDOW_FIELDS = (
        "writes_accepted",
        "write_small",
        "write_medium",
        "write_large",
        "resize_ws_accepted",
        "resize_ws_rejected",
        "resize_rest_accepted",
        "resize_rest_rejected",
        "waited",
        "write_rejected",
        "attachments",
        "dequeued",
    )

    def __init__(self, sid, mode, *, clock=time.monotonic,
                 congestion_items=CONGESTION_ITEM_THRESHOLD,
                 congestion_bytes=CONGESTION_BYTE_THRESHOLD,
                 congestion_wait=CONGESTION_WAIT_SECONDS,
                 summary_interval=CONGESTION_SUMMARY_INTERVAL,
                 reject_interval=1.0,
                 window_seconds=RECENT_WINDOW_SECONDS,
                 slow_residence_seconds=SLOW_RESIDENCE_SECONDS):
        self.sid = sid
        self.mode = mode
        self._clock = clock
        self.started = clock()
        self._congestion_items = congestion_items
        self._congestion_bytes = congestion_bytes
        self._congestion_wait = congestion_wait
        self._summary_interval = summary_interval
        self._reject_interval = reject_interval
        self._slow_residence_seconds = float(slow_residence_seconds)
        self._slow_residence_ms = int(round(self._slow_residence_seconds * 1000))

        self.writes_accepted = 0
        self.waited_count = 0
        self.writes_rejected = 0
        self.write_small = 0
        self.write_medium = 0
        self.write_large = 0
        self.resize_ws_accepted = 0
        self.resize_ws_rejected = 0
        self.resize_rest_accepted = 0
        self.resize_rest_rejected = 0

        self.inbound_items = 0
        self.inbound_bytes = 0
        self.inbound_items_peak = 0
        self.inbound_bytes_peak = 0

        self.wait_total = 0.0
        self.wait_max = 0.0
        self.dequeued_count = 0
        self.resident_ms_total = 0
        self.resident_ms_max = 0
        self.slow_dequeues = 0
        self.attach_count = 0
        self.repeat_attach_count = 0
        self.replay_frames = 0
        self.subscriber_limit_hits = 0
        self.congestion_events = 0
        self.merged_congestion_events = 0

        # 一次拥塞回合的累计快照：结束时只做差值，不需要逐条样本/后台任务
        self._episode_active = False
        self._episode_started = 0.0
        self._episode_start_logged = False
        self._episode_snapshot = {}
        self._episode_peak_items = 0
        self._episode_peak_bytes = 0
        self._episode_resident_max = 0

        # 有界的近端窗口：固定秒数的小桶，推进时只清空被越过的桶
        self._window_seconds = max(1.0, float(window_seconds))
        self._window_origin = self.started
        self._window_tick = 0
        self._window_buckets = [self._empty_window()
                                for _ in range(int(math.ceil(self._window_seconds)))]

        self._congested = False
        self._last_summary = 0.0
        self._last_reject_log = None
        self._reject_suppressed = 0
        self._last_congestion_log = None
        self._congestion_log_suppressed = 0
        self._last_slow_log = None
        self._slow_suppressed = 0
        self._closed_logged = False

    # ---------- 近端窗口 ----------

    def _empty_window(self):
        return {name: 0 for name in self.WINDOW_FIELDS}

    def _advance_window(self, now):
        tick = int(now - self._window_origin)
        if tick <= self._window_tick:
            return self._window_buckets[self._window_tick % len(self._window_buckets)]
        size = len(self._window_buckets)
        if tick - self._window_tick >= size:
            indexes = range(size)
        else:
            indexes = (step % size for step in range(self._window_tick + 1, tick + 1))
        for index in indexes:
            self._window_buckets[index] = self._empty_window()
        self._window_tick = tick
        return self._window_buckets[tick % size]

    def _bump(self, field, now, amount=1):
        self._advance_window(now)[field] += amount

    def _window_value(self, field):
        return sum(bucket[field] for bucket in self._window_buckets)

    def _window_span(self, now):
        return min(self._window_seconds, max(0.001, now - self._window_origin))

    # ---------- 计数 ----------

    def note_write(self, chars):
        """记一条已通过协议校验的 write（不论之后放不放得下）。"""
        now = self._clock()
        if chars <= WRITE_SMALL_MAX_CHARS:
            self.write_small += 1
            self._bump("write_small", now)
        elif chars <= WRITE_MEDIUM_MAX_CHARS:
            self.write_medium += 1
            self._bump("write_medium", now)
        else:
            self.write_large += 1
            self._bump("write_large", now)

    def note_enqueued(self, kind, byte_size):
        now = self._clock()
        if kind == "write":
            self.writes_accepted += 1
            self._bump("writes_accepted", now)
        elif kind == "resize_ws":
            self.resize_ws_accepted += 1
            self._bump("resize_ws_accepted", now)
        elif kind == "resize_rest":
            self.resize_rest_accepted += 1
            self._bump("resize_rest_accepted", now)
        self.inbound_items += 1
        self.inbound_bytes += max(0, int(byte_size))
        self.inbound_items_peak = max(self.inbound_items_peak, self.inbound_items)
        self.inbound_bytes_peak = max(self.inbound_bytes_peak, self.inbound_bytes)
        if self._episode_active:
            self._episode_peak_items = max(self._episode_peak_items, self.inbound_items)
            self._episode_peak_bytes = max(self._episode_peak_bytes, self.inbound_bytes)
        self.observe(now)

    def note_dequeued(self, byte_size, residence_seconds=None):
        now = self._clock()
        self.inbound_items = max(0, self.inbound_items - 1)
        self.inbound_bytes = max(0, self.inbound_bytes - max(0, int(byte_size)))
        if residence_seconds is not None:
            self._note_residence(residence_seconds, now)
        self.observe(now)

    def _note_residence(self, seconds, now):
        seconds = max(0.0, float(seconds))
        milliseconds = int(round(seconds * 1000))
        self.dequeued_count += 1
        self.resident_ms_total += milliseconds
        self.resident_ms_max = max(self.resident_ms_max, milliseconds)
        if self._episode_active:
            self._episode_resident_max = max(self._episode_resident_max, milliseconds)
        self._bump("dequeued", now)
        if seconds < self._slow_residence_seconds:
            return
        self.slow_dequeues += 1
        allowed, suppressed = self._slow_log_allowed(now)
        if allowed:
            logger.warning(self.render("slow_dequeue", now=now,
                                       resident_ms=milliseconds, merged=suppressed))

    def note_wait(self, seconds):
        seconds = max(0.0, float(seconds))
        self.wait_total += seconds
        self.wait_max = max(self.wait_max, seconds)
        if not self._congested and seconds >= self._congestion_wait:
            self._enter_congestion("wait")

    def note_waited(self):
        self.waited_count += 1
        self._bump("waited", self._clock())

    def note_reject(self, kind, reason="inbound_full"):
        now = self._clock()
        if kind == "write":
            self.writes_rejected += 1
            self._bump("write_rejected", now)
        elif kind == "resize_ws":
            self.resize_ws_rejected += 1
            self._bump("resize_ws_rejected", now)
        elif kind == "resize_rest":
            self.resize_rest_rejected += 1
            self._bump("resize_rest_rejected", now)
        self._log_reject(kind, reason)

    def note_attach(self, replay_frames):
        self.attach_count += 1
        self.replay_frames += max(0, int(replay_frames))
        self._bump("attachments", self._clock())

    def note_repeat_attach(self):
        self.repeat_attach_count += 1

    def note_subscriber_reject(self):
        self.subscriber_limit_hits += 1

    def reset_backlog(self):
        """清空当前积压计数并返回被清掉的值（会话关闭时记录丢弃量）。"""
        dropped = (self.inbound_items, self.inbound_bytes)
        self.inbound_items = 0
        self.inbound_bytes = 0
        return dropped

    # ---------- 稀疏日志 ----------

    def _sparse_log_allowed(self, now):
        """拥塞汇总的最小间隔；被压掉的事件数带回下一次。"""
        if self._last_congestion_log is None or now - self._last_congestion_log >= self._summary_interval:
            merged = self._congestion_log_suppressed
            self._last_congestion_log = now
            self._congestion_log_suppressed = 0
            return True, merged
        self._congestion_log_suppressed += 1
        self.merged_congestion_events += 1
        return False, 0

    def _slow_log_allowed(self, now):
        """慢出队日志的独立节流；被压掉的次数只用于这类日志。"""
        if self._last_slow_log is None or now - self._last_slow_log >= self._summary_interval:
            suppressed = self._slow_suppressed
            self._last_slow_log = now
            self._slow_suppressed = 0
            return True, suppressed
        self._slow_suppressed += 1
        return False, 0

    def _episode_counters(self):
        return {
            "write_small": self.write_small,
            "write_medium": self.write_medium,
            "write_large": self.write_large,
            "resize_ws_accepted": self.resize_ws_accepted,
            "resize_ws_rejected": self.resize_ws_rejected,
            "resize_rest_accepted": self.resize_rest_accepted,
            "resize_rest_rejected": self.resize_rest_rejected,
            "waited": self.waited_count,
            "rejected": self.writes_rejected + self.resize_ws_rejected + self.resize_rest_rejected,
            "wait_total": self.wait_total,
            "resident_total": self.resident_ms_total,
        }

    def _start_episode(self, now):
        self._episode_active = True
        self._episode_started = now
        self._episode_start_logged = False
        self._episode_snapshot = self._episode_counters()
        self._episode_peak_items = self.inbound_items
        self._episode_peak_bytes = self.inbound_bytes
        self._episode_resident_max = 0

    def _finish_episode(self, now):
        """返回本回合的差值字段；回合结束后不再重复计算。"""
        if not self._episode_active:
            return {}
        self._episode_active = False
        base = self._episode_snapshot
        return {
            "episode_ms": int(round(max(0.0, now - self._episode_started) * 1000)),
            "episode_write_small": self.write_small - base["write_small"],
            "episode_write_medium": self.write_medium - base["write_medium"],
            "episode_write_large": self.write_large - base["write_large"],
            "episode_resize_ws_accepted": self.resize_ws_accepted - base["resize_ws_accepted"],
            "episode_resize_ws_rejected": self.resize_ws_rejected - base["resize_ws_rejected"],
            "episode_resize_rest_accepted": self.resize_rest_accepted - base["resize_rest_accepted"],
            "episode_resize_rest_rejected": self.resize_rest_rejected - base["resize_rest_rejected"],
            "episode_waited": self.waited_count - base["waited"],
            "episode_rejected": (self.writes_rejected + self.resize_ws_rejected
                                + self.resize_rest_rejected) - base["rejected"],
            "episode_wait_ms_total": int(round((self.wait_total - base["wait_total"]) * 1000)),
            "episode_resident_ms_total": self.resident_ms_total - base["resident_total"],
            "episode_resident_ms_max": self._episode_resident_max,
            "episode_inbound_items_peak": self._episode_peak_items,
            "episode_inbound_bytes_peak": self._episode_peak_bytes,
        }

    def _enter_congestion(self, reason):
        now = self._clock()
        self._congested = True
        self.congestion_events += 1
        self._last_summary = now
        self._start_episode(now)
        allowed, merged = self._sparse_log_allowed(now)
        self._episode_start_logged = allowed
        if allowed:
            logger.warning(self.render("congestion_start", now=now, reason=reason, merged=merged))

    def observe(self, now=None):
        now = self._clock() if now is None else now
        above = (self.inbound_items >= self._congestion_items
                 or self.inbound_bytes >= self._congestion_bytes)
        if not self._congested:
            if above:
                self._enter_congestion("backlog")
            return
        # 回落到阈值的一半以下才算恢复，避免在边界上来回抖动
        if (self.inbound_items <= self._congestion_items // 2
                and self.inbound_bytes <= self._congestion_bytes // 2):
            self._congested = False
            episode = self._finish_episode(now)
            if self._episode_start_logged:
                # 已记录的起点必须有且只有一次合并结束摘要；即使刚起步/刚恢复也不被 5 秒节流吞掉
                merged = self._congestion_log_suppressed
                self._congestion_log_suppressed = 0
                self._last_congestion_log = now
                logger.info(self.render("congestion_recover", now=now, merged=merged, **episode))
            else:
                # 起点本身被节流：结束也作为被合并的事件计数，不单独刷日志
                self._congestion_log_suppressed += 1
                self.merged_congestion_events += 1
        elif now - self._last_summary >= self._summary_interval:
            self._last_summary = now
            allowed, merged = self._sparse_log_allowed(now)
            if allowed:
                logger.info(self.render("congestion_summary", now=now, merged=merged))

    def _log_reject(self, kind, reason):
        now = self._clock()
        if self._last_reject_log is None or now - self._last_reject_log >= self._reject_interval:
            suppressed = self._reject_suppressed
            self._last_reject_log = now
            self._reject_suppressed = 0
            logger.warning(self.render("reject", now=now, source="session",
                                       reason=reason, kind=kind, suppressed=suppressed))
        else:
            self._reject_suppressed += 1

    # ---------- 输出 ----------

    def _fields(self, now):
        """render 与 snapshot 共用同一份字段，避免两处漂移。"""
        self._advance_window(now)
        period = max(0.0, now - self.started)
        window_span = self._window_span(now)
        window_accepted = self._window_value("writes_accepted")
        return [
            ("sid", self.sid),
            ("mode", self.mode),
            ("stats_period_ms", int(period * 1000)),
            ("window_ms", int(round(window_span * 1000))),
            ("window_writes_per_s", round(window_accepted / window_span, 3)),
            ("window_writes_accepted", window_accepted),
            ("window_write_small", self._window_value("write_small")),
            ("window_write_medium", self._window_value("write_medium")),
            ("window_write_large", self._window_value("write_large")),
            ("window_resize_ws_accepted", self._window_value("resize_ws_accepted")),
            ("window_resize_ws_rejected", self._window_value("resize_ws_rejected")),
            ("window_resize_rest_accepted", self._window_value("resize_rest_accepted")),
            ("window_resize_rest_rejected", self._window_value("resize_rest_rejected")),
            ("window_waited_inputs", self._window_value("waited")),
            ("window_writes_rejected", self._window_value("write_rejected")),
            ("window_dequeued", self._window_value("dequeued")),
            ("window_attachments", self._window_value("attachments")),
            ("writes_accepted", self.writes_accepted),
            ("waited_count", self.waited_count),
            ("writes_rejected", self.writes_rejected),
            ("write_small", self.write_small),
            ("write_medium", self.write_medium),
            ("write_large", self.write_large),
            ("resize_ws_accepted", self.resize_ws_accepted),
            ("resize_ws_rejected", self.resize_ws_rejected),
            ("resize_rest_accepted", self.resize_rest_accepted),
            ("resize_rest_rejected", self.resize_rest_rejected),
            ("inbound_items", self.inbound_items),
            ("inbound_bytes", self.inbound_bytes),
            ("inbound_items_peak", self.inbound_items_peak),
            ("inbound_bytes_peak", self.inbound_bytes_peak),
            ("items_unit", "queued_messages"),
            ("bytes_unit", "retained_est"),
            ("wait_ms_total", int(round(self.wait_total * 1000))),
            ("wait_ms_max", int(round(self.wait_max * 1000))),
            ("resident_ms_total", self.resident_ms_total),
            ("resident_ms_max", self.resident_ms_max),
            ("dequeued_count", self.dequeued_count),
            ("slow_dequeues", self.slow_dequeues),
            ("attach_count", self.attach_count),
            ("repeat_attach_count", self.repeat_attach_count),
            ("replay_frames", self.replay_frames),
            ("subscriber_limit_hits", self.subscriber_limit_hits),
            ("congestion_events", self.congestion_events),
            ("merged_congestion_events", self.merged_congestion_events),
        ]

    def render(self, event, now=None, **extra):
        now = self._clock() if now is None else now
        fields = self._fields(now)
        fields.extend(extra.items())
        return _format(event, fields)

    def snapshot(self):
        return dict(self._fields(self._clock()))

    def _close_is_noteworthy(self, dropped_items, dropped_bytes):
        """普通会话无拥塞、无拒绝、无长驻留时不留关闭摘要。"""
        return bool(
            dropped_items or dropped_bytes
            or self.congestion_events or self.merged_congestion_events
            or self.writes_rejected or self.resize_ws_rejected or self.resize_rest_rejected
            or self.subscriber_limit_hits or self.slow_dequeues
            or self.resident_ms_max >= self._slow_residence_ms
            or int(round(self.wait_max * 1000)) >= int(round(self._congestion_wait * 1000))
        )

    def log_closed(self, oldest_pending_ms=None):
        """会话释放时按需记一次摘要；返回是否真的写了日志。"""
        if self._closed_logged:
            return False
        self._closed_logged = True
        now = self._clock()
        episode = self._finish_episode(now) if self._episode_active else {}
        dropped_items, dropped_bytes = self.reset_backlog()
        self._congested = False
        if not self._close_is_noteworthy(dropped_items, dropped_bytes):
            return False
        logger.info(self.render(
            "closed", now=now, final_action="closed",
            dropped_items=dropped_items, dropped_bytes=dropped_bytes,
            dropped_oldest_ms=0 if oldest_pending_ms is None else max(0, int(oldest_pending_ms)),
            **episode))
        return True
