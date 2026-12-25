# -*- coding: utf-8 -*-
"""终端会话协议 v1 的编解码与校验（SPEC 第 4 节）。

全部是纯函数，只依赖标准库：消息与帧的格式、键顺序以
server/tests/fixtures/webssh_protocol_vectors.json 为准，前端 protocol.js 是它的对偶实现。
"""
import json

PROTOCOL_VERSION = 1
OUTPUT_TAG = b"\x01"
MAX_OUTPUT_FRAME_CHARS = 32768
MAX_INPUT_CHARS = 65536

# 控制帧序列化时的键顺序（SPEC 4.4 节）；不在这张表里的键按原序排在其后
KEY_ORDER = (
    "v", "t", "s", "d", "cols", "rows", "status",
    "history_bytes", "history_frames", "code", "message", "fatal",
)

CLIENT_MESSAGE_TYPES = ("attach", "write", "resize", "ping", "detach")
# 携带会话号 s 的客户端消息
MESSAGES_WITH_SESSION = ("attach", "write", "resize")

BAD_FRAME = "BAD_FRAME"
BAD_INPUT = "BAD_INPUT"

MIN_TERMINAL_SIZE = 1
MAX_TERMINAL_SIZE = 1000


class ProtocolError(Exception):
    """协议层错误；code 是 SPEC 4.2 节的错误码字符串。"""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


def encode_control(message: dict) -> str:
    """把控制帧序列化成文本：已知键按 KEY_ORDER 在前，分隔符不带空格，不转义非 ASCII 字符。"""
    ordered = {}
    for key in KEY_ORDER:
        if key in message:
            ordered[key] = message[key]
    for key, value in message.items():
        if key not in ordered:
            ordered[key] = value
    return json.dumps(ordered, ensure_ascii=False, separators=(",", ":"))


def decode_control(text: str) -> dict:
    """把控制帧文本解析成字典；不是 v1 的 JSON 对象时抛 BAD_FRAME。"""
    try:
        message = json.loads(text)
    except (TypeError, ValueError):
        raise ProtocolError(BAD_FRAME, "控制帧不是合法的 JSON") from None
    if not isinstance(message, dict):
        raise ProtocolError(BAD_FRAME, "控制帧不是 JSON 对象")
    version = message.get("v")
    # JSON 的 true 与 1 相等，要单独排除
    if isinstance(version, bool) or version != PROTOCOL_VERSION:
        raise ProtocolError(BAD_FRAME, "控制帧的协议版本不是 v%d" % PROTOCOL_VERSION)
    return message


def encode_output(text: str) -> bytes:
    """把终端输出编码成二进制输出帧：首字节 0x01，其后是 UTF-8 文本。"""
    return OUTPUT_TAG + text.encode("utf-8", "replace")


def decode_output(data: bytes) -> str:
    """把二进制输出帧解码成文本；首字节不是 0x01 时抛 BAD_FRAME，非法 UTF-8 换成 U+FFFD。"""
    if bytes(data[:1]) != OUTPUT_TAG:
        raise ProtocolError(BAD_FRAME, "输出帧的首字节不是 0x01")
    return bytes(data[1:]).decode("utf-8", "replace")


def _is_high_surrogate(char: str) -> bool:
    return "\ud800" <= char <= "\udbff"


def _is_low_surrogate(char: str) -> bool:
    return "\udc00" <= char <= "\udfff"


def split_output(text: str) -> list:
    """把文本切成每段不超过 MAX_OUTPUT_FRAME_CHARS 个字符的若干段。

    空文本返回空列表。切分点落在一个代理对（以 "\\ud83d\\ude00" 这类形式写在字符串里）中间时
    向前挪一个字符，保证每一段都能单独按 UTF-8 编码。
    """
    if not text:
        return []
    if len(text) <= MAX_OUTPUT_FRAME_CHARS:
        return [text]
    frames = []
    start = 0
    total = len(text)
    while start < total:
        end = min(start + MAX_OUTPUT_FRAME_CHARS, total)
        if end < total and _is_low_surrogate(text[end]) and _is_high_surrogate(text[end - 1]):
            end -= 1
        frames.append(text[start:end])
        start = end
    return frames


def _is_int(value) -> bool:
    # bool 是 int 的子类，但 true/false 不是合法的尺寸
    return isinstance(value, int) and not isinstance(value, bool)


def validate_client_message(message: dict) -> None:
    """校验一条已解码的客户端消息；不合法时抛 ProtocolError（BAD_FRAME 或 BAD_INPUT）。"""
    version = message.get("v")
    kind = message.get("t")
    if isinstance(version, bool) or version != PROTOCOL_VERSION or kind not in CLIENT_MESSAGE_TYPES:
        raise ProtocolError(BAD_FRAME, "未知的消息类型或协议版本")
    if kind in MESSAGES_WITH_SESSION:
        session_id = message.get("s")
        if not isinstance(session_id, str) or not session_id:
            raise ProtocolError(BAD_FRAME, "消息缺少会话号 s")
    if kind == "write":
        data = message.get("d")
        if not isinstance(data, str) or not data or len(data) > MAX_INPUT_CHARS:
            raise ProtocolError(BAD_INPUT, "write 的 d 必须是 1 到 %d 个字符的字符串" % MAX_INPUT_CHARS)
        # JSON 解码可能给出未配对的代理字符：它无法按 UTF-8 写进 SSH/PTY，必须在入队前拒绝。
        # ASCII 是绝大多数按键，跳过编码；成对代理转义会被 json 合成一个有效码点，仍能通过。
        if not data.isascii():
            try:
                data.encode("utf-8")
            except UnicodeEncodeError:
                raise ProtocolError(BAD_INPUT, "write 的 d 必须是可按 UTF-8 编码的字符串") from None
    elif kind == "resize":
        for field in ("cols", "rows"):
            value = message.get(field)
            if not _is_int(value) or not MIN_TERMINAL_SIZE <= value <= MAX_TERMINAL_SIZE:
                raise ProtocolError(
                    BAD_INPUT,
                    "resize 的 %s 必须是 %d 到 %d 的整数" % (field, MIN_TERMINAL_SIZE, MAX_TERMINAL_SIZE),
                )


def error_message(code: str, message: str, fatal: bool) -> dict:
    """构造一条 error 控制帧；fatal 为 True 时服务端随后关闭连接。"""
    return {"v": PROTOCOL_VERSION, "t": "error", "code": code, "message": message, "fatal": fatal}
