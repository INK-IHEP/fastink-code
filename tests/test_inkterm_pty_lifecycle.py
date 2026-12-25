"""PTY/FD 生命周期：外部关闭与自然 EOF 的关闭都是幂等的（不会二次关闭）。"""

import asyncio
import os
import sys
import threading
import time
from pathlib import Path

# server.py 的 `from apps.webssh...` 需要 app 目录在 sys.path 上；
# 自己插入，不依赖外部 PYTHONPATH（CI 的 pythonpath=. 里没有它）
APP_DIR = Path(__file__).parents[1] / "src" / "fastink" / "computing" / "apps" / "inkterm"
sys.path.insert(0, str(APP_DIR))

from fastink.computing.apps.inkterm.server import LocalPtyManager


def test_stop_shell_is_idempotent():
    manager = LocalPtyManager()
    pid, fd = os.openpty()
    data = {"master_fd": fd, "pid": None, "closing": False,
            "loop": asyncio.new_event_loop()}

    manager._stop_shell(data)
    assert data["master_fd"] is None, "_stop_shell 关闭后必须置空"

    # 第二次调用：字段已空，不能再 close，也不能抛错（这是幂等的直接证据）
    manager._stop_shell(data)
    assert data["master_fd"] is None


def test_natural_eof_closes_once_without_error():
    """自然退出（/bin/true 立即结束）后读线程收尾：master_fd 已置空且不抛错。"""
    import pty
    manager = LocalPtyManager()

    class Channel:
        def __init__(self):
            self.sent = []

        async def send_text(self, text):
            self.sent.append(text)

        def end_session(self):
            pass

    channel = Channel()
    # pty.fork 会在父进程关掉 slave，子进程退出时 master 才 EOF（os.openpty + 手动
    # fork 的话 slave 留在父进程，读线程永远不结束）
    pid, fd = pty.fork()
    if pid == 0:
        os.execv("/bin/true", ["true"])
        os._exit(127)
    data = {
        "websocket": channel,
        "loop": asyncio.new_event_loop(),
        "master_fd": fd,
        "pid": pid,
        "closing": False,
    }

    reader = threading.Thread(target=manager._read_loop, args=(data,), daemon=True)
    reader.start()
    reader.join(timeout=15)
    assert not reader.is_alive(), "读线程应在自然 EOF 后退出"
    assert data["master_fd"] is None
    manager._stop_shell(data)  # 已经自然收尾后再调外部关闭：不能再碰 fd
