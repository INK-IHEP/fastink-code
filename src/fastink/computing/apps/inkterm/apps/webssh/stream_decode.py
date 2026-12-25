"""UTF-8 流式解码：pty 每次只读出一小块字节，一个多字节字符可能被切在两块之间。

逐块独立 decode 有两种坏结果：块尾恰好是残缺字符时，要么整块抛 UnicodeDecodeError，
要么用 errors="ignore" 把残缺字节连同那个字一起丢掉。
增量解码器会把不完整的尾字节留到下一块拼齐后再输出，所以每个读循环应各持有一个本解码器。"""
import codecs


class Utf8StreamDecoder:
    """按顺序喂入字节块并返回文本的解码器；一个实例只服务一个字节流，不要跨读循环共用。"""

    def __init__(self):
        self._decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")

    def feed(self, data: bytes, final: bool = False) -> str:
        """送入一块字节，返回此刻已经能确定的文本；残缺的尾字节被暂存，不输出也不丢弃。

        非法字节会变成一个 U+FFFD。final=True 表示流到此结束，仍残缺的尾巴输出为一个 U+FFFD。
        """
        return self._decoder.decode(data, final)
