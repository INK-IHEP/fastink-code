#!/bin/bash
#
# Per-app entrypoint invoked by ../../shell.sh after the shared setup.

# App-specific env (was scripts/jupyter/shell.sh)
export JUPYTER_BIN="${JUPYTER_BIN:-/cvmfs/slurm.ihep.ac.cn/alma9/anaconda3/envs/jupyter/bin}"
_CVMFS_IPYK="/cvmfs/common.ihep.ac.cn/software/ipykernel"
export JUPYTER_PATH=\
"${_CVMFS_IPYK}/fermiPy/fermiPy_1_4_0/share/jupyter/:"\
"${_CVMFS_IPYK}/Julia/Julia_1_11_5/share/jupyter/:"\
"${_CVMFS_IPYK}/ROOT/ROOT_6_34_4/share/jupyter/:"\
"/cvmfs/slurm.ihep.ac.cn/alma9/junokernel/share/jupyter/:"\
"${JUPYTER_PATH:-}"

APP_PORT="${APP_PORT:-$(get_free_port)}"
APP_CONFIG_FILE="jupyter_config.py"
APP_LOGIN_INFO="app_login.info"
APP_RUN_HOST="`/bin/hostname | /bin/awk -F '.' '{print $1}'`"
APP_TOKEN=$(python3 -c "import secrets; print(secrets.token_urlsafe(32))")
# DEADLINE (soft: when the watchdog starts intervening) and MAX_DEADLINE (hard
# ceiling: never renew past it) come from the shared launcher's helper, so
# jupyter is capped by jobtype.jupyter.htc.max_hours like the other interactive
# apps.  Fall back to the historical soft-only deadline if this script is ever
# run without shell.sh.
if declare -F ink_set_deadlines >/dev/null 2>&1; then
    ink_set_deadlines
else
    DEADLINE=$(( $(date +%s) + INK_INIT_HOURS * 3600 ))
    MAX_DEADLINE=0
fi
BASE_URL="/jupyter/${APP_RUN_HOST}/${APP_PORT}/"

# 判定用的 Python：优先 jupyter 自带，其次系统 python3（只用标准库 urllib/json/os）。
# 不用用户 PATH 里的 python，避免环境差异。
_pick_python() {
    local c
    for c in "${JUPYTER_BIN}/python3" "${JUPYTER_BIN}/python" /usr/bin/python3 /bin/python3; do
        [[ -x "$c" ]] && { echo "$c"; return 0; }
    done
    command -v python3 2>/dev/null
}
INK_PYTHON="$(_pick_python)"

# jupyter 活跃判定：全部使用操作系统级信号，不依赖 Jupyter HTTP API 的时间戳。
# HTTP API 的 terminal last_activity 由 WebSocket 心跳（约 90s）驱动，标签页挂着
# 不动也会持续刷新，不可用。操作系统信号不经过 WebSocket，不会被心跳污染：
#   1) kernel busy —— /api/kernels 的 execution_state，代码 cell 正在跑
#   2) notebook mtime —— 用户在 notebook 里打字，自动保存会刷新 .ipynb 的 mtime
#   3) PTY atime —— 用户在终端里有键盘输入（read(2) 更新 slave PTY 的 atime）
#   4) PTY 子进程 —— 终端里有程序在跑（shell 有子进程，说明不是空等）
# 信号 3/4 通过 /proc/PID/fd 找到 jupyter-server 持有的所有 PTY slave，
# 再读其 atime 和对应 shell 的子进程列表来判断。
is_active() {
    APP_TOKEN="${APP_TOKEN}" APP_PORT="${APP_PORT}" BASE_URL="${BASE_URL}" \
    NOTEBOOK_DIR="${HOME}" INK_ACTIVE_IDLE_SEC="${INK_ACTIVE_IDLE_SEC}" \
    APP_PID="${APP_PID}" \
    "${INK_PYTHON}" - <<'PY' 2>/dev/null
import os, sys, json, time, datetime, urllib.request, stat

port = os.environ["APP_PORT"]; base = os.environ["BASE_URL"]; tok = os.environ["APP_TOKEN"]
win = int(os.environ.get("INK_ACTIVE_IDLE_SEC", "1800"))
ndir = os.path.expanduser(os.environ.get("NOTEBOOK_DIR", "~"))
app_pid = int(os.environ.get("APP_PID", "0"))
now_ts = time.time()

def api(path):
    url = f"http://127.0.0.1:{port}{base}api/{path}"
    req = urllib.request.Request(url, headers={"Authorization": f"token {tok}"})
    with urllib.request.urlopen(req, timeout=5) as r:
        return json.load(r)

# --- 信号 1: kernel busy (来自 HTTP API, 但 busy 状态不会被心跳误触发) ---
try:
    for k in api("kernels"):
        if k.get("execution_state") == "busy":
            sys.exit(0)
except Exception:
    pass  # server 未就绪时跳过，继续看其他信号

# --- 信号 2: notebook 文件 mtime (操作系统级, 自动保存会刷新) ---
try:
    for s in api("sessions"):
        p = s.get("path")
        if not p:
            continue
        try:
            if now_ts - os.stat(os.path.join(ndir, p)).st_mtime <= win:
                sys.exit(0)
        except OSError:
            pass
except Exception:
    pass

# --- 信号 3 + 4: 枚举 jupyter-server 进程树持有的所有 PTY slave ---
# 收集整个进程树 (jupyter-server 及其所有子孙)
def all_pids_in_tree(root):
    """BFS 收集 root 及其所有子孙 PID"""
    result = set()
    queue = [root]
    while queue:
        pid = queue.pop()
        if pid in result:
            continue
        result.add(pid)
        try:
            children = open(f"/proc/{pid}/task/{pid}/children").read().split()
            queue.extend(int(c) for c in children)
        except OSError:
            pass
    return result

if app_pid > 0:
    tree = all_pids_in_tree(app_pid)
    pty_slaves = set()
    for pid in tree:
        fd_dir = f"/proc/{pid}/fd"
        try:
            for fd in os.listdir(fd_dir):
                try:
                    target = os.readlink(f"{fd_dir}/{fd}")
                    # PTY slave 形如 /dev/pts/N
                    if target.startswith("/dev/pts/") and target[9:].isdigit():
                        pty_slaves.add(target)
                except OSError:
                    pass
        except OSError:
            pass

    for pty in pty_slaves:
        try:
            st = os.stat(pty)
            # 信号 3: PTY atime 新鲜 —— 用户最近有键盘输入
            if now_ts - st.st_atime <= win:
                sys.exit(0)
        except OSError:
            pass

    # 信号 4: 任一 PTY slave 对应的 shell 进程有子进程 —— 终端里有程序在跑
    # 找持有 PTY slave 的直接 shell 进程（通常是 bash/sh), 看其 children
    for pid in tree:
        try:
            children_raw = open(f"/proc/{pid}/task/{pid}/children").read().split()
            if not children_raw:
                continue
            # 确认该进程持有 PTY slave (是终端 shell 而非无关进程）
            fd_dir = f"/proc/{pid}/fd"
            has_pty = False
            try:
                for fd in os.listdir(fd_dir):
                    try:
                        t = os.readlink(f"{fd_dir}/{fd}")
                        if t.startswith("/dev/pts/") and t[9:].isdigit():
                            has_pty = True
                            break
                    except OSError:
                        pass
            except OSError:
                pass
            if has_pty:
                sys.exit(0)  # shell 有子进程，说明有命令在运行
        except OSError:
            pass

sys.exit(1)
PY
}

# 看门狗：$1 = jupyter 主进程 PID
# 到期前：不干预。到期后转入看护模式：定期检测，只要用户仍在使用就保持运行，
# 连续 INK_INACTIVE_GRACE 次（默认 3）未检测到使用才关闭。延期有上限：由 ink_past_ceiling 判定（INK_MAX_HOURS，
# 或票据无法续期时退化为票据到期时刻），不再无限延期。
watchdog() {
    local app_pid=$1
    # 与 shell.sh 的 ink_watchdog 一致：活跃检测是瞬时采样，连续
    # INK_INACTIVE_GRACE 次（默认 3）未检测到使用才关闭，任一次活跃即清零。
    local grace="${INK_INACTIVE_GRACE:-3}" misses=0
    [[ "$grace" =~ ^[1-9][0-9]*$ ]] || grace=3
    while kill -0 "$app_pid" 2>/dev/null; do
        # Keep the Kerberos TGT / AFS tokens fresh (self-throttled to once per
        # INK_KRB_RENEW_HOURS) so an extended session does not lose /afs access
        # when the initial ticket lapses.  Guarded so this script is also safe
        # if ever run without the shared launcher.
        declare -F ink_renew_krb >/dev/null 2>&1 && ink_renew_krb
        now=$(date +%s)
        # Absolute ceiling, checked BEFORE the deadline gate so it really is
        # absolute: a max_hours below init_hours still stops at max_hours, and a
        # ticket that dies before DEADLINE ends the job when it dies.  No-op when
        # no ceiling is configured (MAX_DEADLINE=0).  See shell.sh's
        # ink_watchdog for the full rationale.
        if declare -F ink_past_ceiling >/dev/null 2>&1 && ink_past_ceiling "$now"; then
            echo "[INK] 已达运行时长上限（${INK_MAX_HOURS}h，或票据无法续期且已失效），不再延期，正常关闭 Jupyter。"
            kill -TERM "$app_pid" 2>/dev/null
            break
        fi
        if (( now >= DEADLINE )); then
            if is_active; then
                if (( misses > 0 )); then
                    echo "[INK] 已到期，活跃度恢复（此前连续 ${misses} 次未检测到），保持运行。"
                else
                    echo "[INK] 已到期但用户仍在使用，保持运行。"
                fi
                misses=0
            else
                misses=$(( misses + 1 ))
                if (( misses >= grace )); then
                    echo "[INK] 已到期且连续 ${misses} 次未检测到使用，正常关闭 Jupyter。"
                    kill -TERM "$app_pid" 2>/dev/null
                    break
                fi
                echo "[INK] 已到期且未检测到使用（${misses}/${grace}），${INK_CHECK_INTERVAL}s 后复查。"
            fi
        fi
        sleep "$INK_CHECK_INTERVAL"
    done
}

(
umask 077
cat > "${APP_CONFIG_FILE}" << EOL
c.ServerApp.ip = '0.0.0.0'
c.ServerApp.port = ${APP_PORT}
c.ServerApp.port_retries = 0
c.ServerApp.token = "${APP_TOKEN}"
c.ServerApp.open_browser = False
c.ServerApp.base_url = "/jupyter/${APP_RUN_HOST}/${APP_PORT}/"
c.ServerApp.allow_origin = '*'
c.ServerApp.disable_check_xsrf = True
EOL
)

/bin/echo "{\"HOST\": \"${APP_RUN_HOST}\", \"PORT\": \"${APP_PORT}\", \"TOKEN\": \"${APP_TOKEN}\"}" > ${APP_LOGIN_INFO}
unset PYTHONPATH


echo "[INK] Jupyter 初始时长 ${INK_INIT_HOURS} 小时，初始截止：$(date -d @${DEADLINE} '+%F %T')"
(( ${MAX_DEADLINE:-0} > 0 )) && echo "[INK] Jupyter 最大运行上限 ${INK_MAX_HOURS} 小时（$(date -d @${MAX_DEADLINE} '+%F %T')）；到期后即使仍在使用也不再延期。"

# 后台启动 jupyter，看门狗守护其 PID
${JUPYTER_BIN}/jupyter-lab --config=${APP_CONFIG_FILE} --notebook-dir=~ 2>&1 &
APP_PID=$!
export APP_PID

trap 'kill -TERM ${APP_PID} 2>/dev/null' INT TERM

watchdog "${APP_PID}" &
WATCHDOG_PID=$!

wait "${APP_PID}"
EXIT_CODE=$?
kill "${WATCHDOG_PID}" 2>/dev/null
exit ${EXIT_CODE}