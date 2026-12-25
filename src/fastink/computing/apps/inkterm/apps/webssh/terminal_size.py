"""终端尺寸设置（resize）。

pexpect 启动 ssh 时会自己开一对 pty：ssh 挂在它的 slave 上，master 是 child_fd。
密码路径里 session_data["pty_master_fd"] 存的却是事后另开的一对无关 pty（「影子」pty）的 master，
ssh 并不在它上面：对它做 TIOCSWINSZ 再给 ssh 补发 SIGWINCH，ssh 读到的仍是旧尺寸。
所以 pexpect 路径必须改 pexpect 自己的 master fd（由包装类的 master_fd 属性暴露），
只有 asyncio 子进程（Kerberos 路径）才用 session_data["pty_master_fd"]。
内核在 TIOCSWINSZ 时会向该 pty 的前台进程组投递 SIGWINCH，设置尺寸本身不需要任何等待。"""
import platform
import struct
from typing import Optional

# Platform-specific imports
if platform.system() != 'Windows':
    import fcntl
    import termios
else:
    # Alternative solution for Windows platform
    fcntl = None
    termios = None


def resolve_terminal_fd(session_data, ssh_process) -> Optional[int]:
    """返回应当对其设置窗口大小的 pty master fd，找不到时返回 None。"""
    master_fd = getattr(ssh_process, "master_fd", None)
    if master_fd is None:
        master_fd = session_data.get("pty_master_fd")
    return master_fd


def apply_terminal_size(master_fd, cols: int, rows: int) -> bool:
    """对 master_fd 做 TIOCSWINSZ；fd 无效或平台不支持时返回 False。"""
    if fcntl is None or termios is None or not isinstance(master_fd, int) or master_fd < 0:
        return False
    try:
        fcntl.ioctl(master_fd, termios.TIOCSWINSZ, struct.pack("HHHH", rows, cols, 0, 0))
    except OSError:
        return False
    return True
