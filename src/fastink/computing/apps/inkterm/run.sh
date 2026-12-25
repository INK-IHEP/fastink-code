#!/bin/bash
#
# inkterm — user-private character-terminal job.
#
# 架构: 浏览器 → https://<site>/inkterm/<node>/<port>/…
#       → inkfront 443（backend.auth 会话鉴权）→ FastINK nginx overlay（剥前缀）
#       → worker <node-ip>:APP_PORT（server.py，本地 PTY）
#
# $1 = HTCondor ClusterId，$2 = 站点 origin（prepare_submit 传入），$3 = 作业 owner。
# server.py / wsproto.py / apps/webssh/* 由 JobApp.extra_files 随 run.sh 一起上传。
#
# init_hours 默认 24h（全局 job_time.walltime），
# 到期按活跃续期，max_hours（IHEP overlay 为 168）封顶，连续 INK_INACTIVE_GRACE 次
# 未检测到使用才回收。活跃 = WS 入站心跳 ∪ PTY 活子进程 ∪ CPU，**不含**"连接还开着"。

set -u

# HTCondor 把 $(ClusterId) 展开为第一个参数；Slurm 在 sbatch 后才知道作业号，
# 因此直接用调度器注入的 SLURM_JOB_ID，避免把字面量 $(ClusterId) 报告给门户。
JOB_ID="${SLURM_JOB_ID:-${1:-0}}"
export INKTERM_JOB_ID="${JOB_ID}"
SITE_ORIGIN="${2:?missing site origin (prepare_submit)}"
INK_OWNER="${3:?missing owner username (prepare_submit)}"

cd "$(dirname "$0")"
APP_PATH="$(pwd)"
APP_LOGIN_INFO="app_login.info"
APP_RUN_HOST="$(/bin/hostname | /bin/awk -F '.' '{print $1}')"
BIND_IP="$(getent ahostsv4 "${APP_RUN_HOST}" 2>/dev/null | /bin/awk 'NR==1{print $1}')"
[ -z "${BIND_IP}" ] && BIND_IP="$(/bin/hostname -i 2>/dev/null | /bin/awk '{print $1}')"
PORT="$(get_free_port)"
# key 只出现在 app_login.info（0600）与 connect() 的返回值里，不进日志、不进 argv。
KEY="$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')"
PUBLIC_URL="${SITE_ORIGIN%/}/inkterm/${APP_RUN_HOST}/${PORT}"

export INKTERM_HOST="${BIND_IP}"
export INKTERM_PORT="${PORT}"
export INKTERM_KEY="${KEY}"
export INKTERM_PUBLIC_PREFIX="/inkterm/${APP_RUN_HOST}/${PORT}/"
export INKTERM_OWNER="${INK_OWNER}"
export INKTERM_COOKIE_SECURE="${INKTERM_COOKIE_SECURE:-1}"
export INK_HEARTBEAT_FILE="${APP_PATH}/.ink_heartbeat"
umask 077

# 活跃信号直接用共享的 ink_active_codeserver：心跳 mtime ∪ ink_active_pty ∪ CPU。
# 刻意不算"WS 连接还开着"：一个忘了关的标签页会让作业永远不死。
ink_active_inkterm() {
    ink_active_codeserver
}

python3 "${APP_PATH}/server.py" &
APP_PID=$!

# readiness：最多 120s。健康检查不需要 key（/health 是开放端点）。
ready=0
for _ in $(seq 1 60); do
    if curl -fsS --max-time 2 "http://${BIND_IP}:${PORT}/health" >/dev/null 2>&1; then
        ready=1
        break
    fi
    if ! kill -0 "${APP_PID}" 2>/dev/null; then
        break
    fi
    sleep 2
done
if [ "${ready}" != "1" ]; then
    echo "[INK] ERROR: inkterm server did not become healthy on ${BIND_IP}:${PORT}" >&2
    kill -TERM "${APP_PID}" 2>/dev/null
    exit 1
fi

printf '{"HOST": "%s", "PORT": "%s", "KEY": "%s", "PUBLIC_URL": "%s"}\n' \
    "${APP_RUN_HOST}" "${PORT}" "${KEY}" "${PUBLIC_URL}" > "${APP_LOGIN_INFO}"
chmod 600 "${APP_LOGIN_INFO}"

echo "[INK] inkterm ready: ${PUBLIC_URL} (owner=${INK_OWNER}, tabs<=8)"

# 共享看门狗：到期前不干预，之后按 ink_active_inkterm 续期；上限由
# ink_past_ceiling（max_hours / 票据失效）判定。函数来自共享 shell.sh。
ink_set_deadlines
ink_watchdog "${APP_PID}" "inkterm" ink_active_inkterm &
WATCHDOG_PID=$!

trap 'kill -TERM ${APP_PID} 2>/dev/null' INT TERM
wait "${APP_PID}"
