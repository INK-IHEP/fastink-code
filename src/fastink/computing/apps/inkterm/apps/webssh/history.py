# -*- coding: utf-8 -*-
"""终端历史回放的净化器与历史缓冲（SPEC 第 6 节）。只依赖标准库。

净化规则移植自 OpenChamber 的 packages/web/server/lib/terminal/history.ts（上游版本 3a0dbea，MIT 许可），逻辑照搬；
许可证全文见同目录的 THIRD_PARTY_NOTICES.md。
剥掉"查询类"控制序列（终端收到后会回话的那些：光标位置报告、器件属性、OSC 颜色查询、
同步输出模式的查询与应答），其余内容原样保留；被切在两段之间的序列留到下一段再判断。
"""
import re
from collections import deque

# 单个控制序列允许的最大长度（按字符数计）；超过后丢弃已攒的内容，只在终止符处恢复
MAX_CONTROL_SEQUENCE_CHARS = 8 * 1024

KIND_CSI = "csi"
KIND_OSC = "osc"
KIND_STRING = "string"
KIND_ESCAPE = "escape"
# 上一段末尾只剩一个 ESC，还看不出后面是哪一种序列
KIND_INTRODUCER = "introducer"

# 六种起始字节：ESC(0x1b)、DCS(0x90)、CSI(0x9b)、OSC(0x9d)、PM(0x9e)、APC(0x9f)
_INTRODUCER_CODES = (0x1B, 0x90, 0x9B, 0x9D, 0x9E, 0x9F)
_INTRODUCER_RE = re.compile("[\x1b\x90\x9b\x9d\x9e\x9f]")

_CSI_CURSOR_REPORT_RE = re.compile(r"[0-9;?]*")             # CSI … R 光标位置报告
_CSI_DEVICE_REPORT_RE = re.compile(r"[>0-9;?]*")            # CSI … c 器件属性
_CSI_SYNC_QUERY_RE = re.compile(r"\?2031(?:;[0-9]+)?\$")    # CSI ? 2031 p / … $ y 同步输出
_OSC_COLOR_QUERY_RE = re.compile(r"(?:10|11|12);(?:\?|rgb:)")  # OSC 10/11/12 ; ? 或 rgb: 颜色查询


def _char_code(text, index):
    """相当于 JS 的 charCodeAt；越界时返回 None（JS 里是 NaN）。"""
    if 0 <= index < len(text):
        return ord(text[index])
    return None


def _is_csi_final_byte(code):
    return 0x40 <= code <= 0x7E


def _should_strip_csi(body, final_byte):
    return (
        final_byte == "n"
        or (final_byte == "R" and _CSI_CURSOR_REPORT_RE.fullmatch(body) is not None)
        or (final_byte == "c" and _CSI_DEVICE_REPORT_RE.fullmatch(body) is not None)
        or (final_byte in ("p", "y") and _CSI_SYNC_QUERY_RE.fullmatch(body) is not None)
        or (final_byte in ("h", "l") and body == "?2031")
    )


def _should_strip_osc(content):
    return _OSC_COLOR_QUERY_RE.match(content) is not None


def _strip_terminator(value):
    if value.endswith("\x1b\\"):
        return value[:-2]
    if value.endswith("\x07") or value.endswith("\x9c"):
        return value[:-1]
    return value


def _find_string_end(text, start, escaped):
    """OSC、DCS 等字符串序列的结束位置（不含）；没结束时返回 None。"""
    if escaped and _char_code(text, start) == 0x5C:
        return start + 1
    for index in range(start, len(text)):
        code = ord(text[index])
        if code == 0x07 or code == 0x9C:
            return index + 1
        if code == 0x1B and _char_code(text, index + 1) == 0x5C:
            return index + 2
    return None


def _find_escape_end(text, start):
    """ESC 加中间字节（0x20-0x2f）再加终止字节（0x30-0x7e）的结束位置（不含）。"""
    cursor = start
    while cursor < len(text) and 0x20 <= ord(text[cursor]) <= 0x2F:
        cursor += 1
    if cursor >= len(text):
        return None
    return cursor + 1 if 0x30 <= ord(text[cursor]) <= 0x7E else cursor


def _control_kind(code):
    if code == 0x5B or code == 0x9B:
        return KIND_CSI
    if code == 0x5D or code == 0x9D:
        return KIND_OSC
    if code in (0x50, 0x5E, 0x5F, 0x90, 0x9E, 0x9F):
        return KIND_STRING
    return KIND_ESCAPE


def _find_control_end(kind, text, start, escaped=False):
    """从 start 起找这一类控制序列的结束位置（不含）；没结束时返回 None。"""
    if kind == KIND_OSC or kind == KIND_STRING:
        return _find_string_end(text, start, escaped)
    if kind == KIND_ESCAPE:
        return _find_escape_end(text, start)
    for cursor in range(start, len(text)):
        if _is_csi_final_byte(ord(text[cursor])):
            return cursor + 1
    return None


def _should_keep_control(kind, sequence, prefix_length):
    if kind == KIND_CSI:
        return not _should_strip_csi(sequence[prefix_length:-1], sequence[-1])
    return kind != KIND_OSC or not _should_strip_osc(_strip_terminator(sequence[prefix_length:]))


def _append_control_text(pending, text, start, end):
    """把 text[start:end] 接到挂起序列的后面；累计超过上限就转为丢弃模式。"""
    if pending["chunks"] is None or start == end:
        return
    length = end - start
    if pending["length"] + length > MAX_CONTROL_SEQUENCE_CHARS:
        pending["chunks"] = None
        pending["length"] = 0
        return
    pending["chunks"].append(text[start:end])
    pending["length"] += length


def _carry_control(kind, prefix_length, text, start):
    """一段在控制序列中间结束时，记下它的状态留到下一段。"""
    pending = {
        "kind": kind,
        "prefixLength": prefix_length,
        "chunks": [],
        "length": 0,
        "escaped": text.endswith("\x1b"),
    }
    _append_control_text(pending, text, start, len(text))
    return pending


def _find_control_introducer(text, start):
    """从 start 起第一个起始字节的下标；没有返回 -1。"""
    match = _INTRODUCER_RE.search(text, start)
    return match.start() if match is not None else -1


def sanitize_terminal_history_chunk(pending, data):
    """净化一段输出，返回 (可见文本, 新的挂起状态)。

    pending 是上一段留下的状态（None 表示没有）。逻辑与参考实现的
    sanitizeTerminalHistoryChunk(pending, data) 逐行对应。
    """
    if pending is None and _find_control_introducer(data, 0) == -1:
        return data, None
    if not data:
        return "", pending
    text = data
    visible = []
    index = 0
    if pending is not None:
        if pending["kind"] == KIND_INTRODUCER:
            # 上一段末尾的 ESC 与这一段拼在一起再判断
            text = "\x1b" + data
        else:
            end = _find_control_end(pending["kind"], data, 0, pending["escaped"])
            _append_control_text(pending, data, 0, len(data) if end is None else end)
            if end is None:
                pending["escaped"] = data.endswith("\x1b")
                return "", pending
            if pending["chunks"] is not None:
                sequence = "".join(pending["chunks"])
                if _should_keep_control(pending["kind"], sequence, pending["prefixLength"]):
                    visible.append(sequence)
            index = end
        pending = None
    while index < len(text):
        code = ord(text[index])
        if code in _INTRODUCER_CODES:
            next_code = _char_code(text, index + 1) if code == 0x1B else code
            if next_code is None:
                return "".join(visible), _carry_control(KIND_INTRODUCER, 1, text, index)
            kind = _control_kind(next_code)
            prefix_length = 2 if code == 0x1B and kind != KIND_ESCAPE else 1
            end = _find_control_end(kind, text, index + prefix_length)
            if end is None:
                return "".join(visible), _carry_control(kind, prefix_length, text, index)
            if end - index <= MAX_CONTROL_SEQUENCE_CHARS:
                sequence = text[index:end]
                if _should_keep_control(kind, sequence, prefix_length):
                    visible.append(sequence)
            index = end
            continue
        run_end = _find_control_introducer(text, index + 1)
        if run_end == -1:
            visible.append(text[index:])
            break
        visible.append(text[index:run_end])
        index = run_end
    return "".join(visible), None


class HistorySanitizer:
    """跨段的终端历史净化器：把查询类控制序列剥掉，其余原样保留。

    每次输出一段就 feed 一次，返回这一段里可以进历史的可见文本；
    被切在两段之间的控制序列由内部状态（pending）衔接。
    """

    def __init__(self):
        self.pending = None

    def feed(self, text: str) -> str:
        """喂入一段输出，返回这一段里可以进历史的可见文本。"""
        visible, self.pending = sanitize_terminal_history_chunk(self.pending, text)
        return visible


def _skip_leading_continuation_bytes(raw, start):
    """把 start 挪到最近的一个 UTF-8 字符首字节上（跳过 0x80-0xbf 的续字节）。"""
    while start < len(raw) and 0x80 <= raw[start] <= 0xBF:
        start += 1
    return start


class HistoryBuffer:
    """会话的历史缓冲：保存净化后的可见文本，按 UTF-8 字节数封顶，超出丢最旧的。"""

    def __init__(self, max_bytes: int = 512 * 1024):
        self.max_bytes = max_bytes
        self._chunks = deque()  # 每项是 (UTF-8 字节数, 文本)
        self._byte_length = 0
        self._text = ""  # 拼接结果的缓存，内容变化后置空

    @property
    def byte_length(self) -> int:
        """当前保存的文本按 UTF-8 计的字节数。"""
        return self._byte_length

    def append(self, text: str) -> None:
        if not text:
            return
        raw = text.encode("utf-8", "replace")
        if len(raw) > self.max_bytes:
            # 这一段自己就超过上限：只留末尾，并从字符边界开始
            start = _skip_leading_continuation_bytes(raw, len(raw) - self.max_bytes)
            kept = raw[start:].decode("utf-8")
            self._chunks.clear()
            self._chunks.append((len(raw) - start, kept))
            self._byte_length = len(raw) - start
            self._text = ""
            return
        self._chunks.append((len(raw), text))
        self._byte_length += len(raw)
        while self._byte_length > self.max_bytes:
            oldest_size, oldest = self._chunks[0]
            overflow = self._byte_length - self.max_bytes
            if overflow >= oldest_size:
                self._chunks.popleft()
                self._byte_length -= oldest_size
                continue
            # 最旧的一段只丢开头；丢掉 overflow 字节后跳到下一个字符边界
            oldest_raw = oldest.encode("utf-8", "replace")
            start = _skip_leading_continuation_bytes(oldest_raw, overflow)
            kept = oldest_raw[start:].decode("utf-8")
            self._chunks[0] = (len(oldest_raw) - start, kept)
            self._byte_length -= start
        self._text = ""

    def text(self) -> str:
        """当前保存的全部历史文本。"""
        if not self._text and self._chunks:
            self._text = "".join(chunk for _, chunk in self._chunks)
        return self._text
