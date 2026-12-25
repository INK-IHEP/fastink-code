#!/bin/bash
#
# DeepSeek Harness (dsh) interactive web job — path-routed entry.
#
# 架构: 浏览器 → https://<site>/dsh/<node>/<port>/<user>/
#       → inkfront 443 (backend.auth) → FastINK nginx overlay（剥前缀）
#       → worker <node-ip>:APP_PORT（dsh web）
#
# dsh web 拒绝通配地址，只接受本机某个具体 IP。端口必须自己选（--public-url
# 启用后横幅只打印公网 URL，看不到监听端口），token 仍从横幅解析；前端资源
# 是相对路径，所以站点 nginx 必须剥前缀。
#
# $1 = HTCondor ClusterId (injected by prepare_submit in __init__.py)

DSH_BIN="${DSH_BIN:-/cvmfs/common.ihep.ac.cn/software/ink/soft/dsh/latest/bin/dsh}"

JOB_ID="${1:-0}"
APP_LOGIN_INFO="app_login.info"
APP_RUN_HOST="$(/bin/hostname | /bin/awk -F '.' '{print $1}')"
# dsh must listen on the same address the proxy will reach: bind the IPv4 that
# APP_RUN_HOST resolves to (falling back to `hostname -i`). Binding a different
# interface's address would leave the proxy dialing a port nobody listens on.
DSH_BIND_IP="$(getent ahostsv4 "${APP_RUN_HOST}" 2>/dev/null | /bin/awk 'NR==1{print $1}')"
[ -z "${DSH_BIND_IP}" ] && DSH_BIND_IP="$(/bin/hostname -i 2>/dev/null | /bin/awk '{print $1}')"
INK_ROOT="$(ink_ink_root)"
DSH_LOG="${APP_PATH}/dsh.log"

# ---- optional per-site environment (binary / trusted host / proxy) ----
DSH_ENV_FILE="${DSH_ENV_FILE:-$(realpath -m -- "${INK_ROOT}/envs/dsh/env.sh")}"
if [ -f "${DSH_ENV_FILE}" ]; then
    echo "[INK] Sourcing DeepSeek env: ${DSH_ENV_FILE}"
    source "${DSH_ENV_FILE}"
fi

# Everything this job writes (dsh log, login info) may carry the process token.
umask 077

# Public origin (https://<host>[:port]) of the site; prepare_submit passes it
# as $2. Either the job is served under <origin>/dsh/<node>/<port>/<user>/,
# or — with computing.dsh_proxy_port set — the site's session proxy serves it
# at <origin>/ where <origin> already carries that port ($4 = "root").
# $2 is normalized by prepare_submit (scheme + no trailing slash) and is not
# an env knob on purpose: a user-set origin would break both the public URL and
# the nginx route. Only --trusted-host stays overridable for odd site setups.
DSH_ORIGIN="${2:?missing site origin (prepare_submit)}"
DSH_TRUSTED_HOST="${DSH_TRUSTED_HOST:-${DSH_ORIGIN#*://}}"
# dsh 0.3.0 dropped connection.requestRejection, so plugins that used it as
# their host-trust fence (whale-balance) fall back to their own loopback
# check and need the proxied authority in DSHW_TRUSTED_HOSTS -- the same
# value dsh gets via --trusted-host. Keep the site override.
export DSHW_TRUSTED_HOSTS="${DSHW_TRUSTED_HOSTS:-${DSH_TRUSTED_HOST}}"
# $4 selects the public entry: "root" means the site's session proxy serves
# this job at <origin>/ (dsh owns the root, so plugin asset URLs that start
# with "/" work); anything else keeps the /dsh/<node>/<port>/<user>/ route.
DSH_ROUTE="${4:-path}"
# Site AI base URL, passed by prepare_submit as $3 ("-" = no site AI).
# Empty means no automatic site-AI embedding; HEPAI_BASE_URL still overrides.
DSH_AI_BASE_URL="${3:-}"
[ "${DSH_AI_BASE_URL}" = "-" ] && DSH_AI_BASE_URL=""
HEPAI_BASE_URL="${HEPAI_BASE_URL:-${DSH_AI_BASE_URL}}"

# ---- dsh binary + its bundled Node ----
if [ ! -x "${DSH_BIN}" ]; then
    echo "[INK] ERROR: dsh binary not found or not executable: ${DSH_BIN}" >&2
    echo "[INK]        set DSH_BIN in .ink/envs/dsh/env.sh or deploy the CVMFS release." >&2
    exit 1
fi
# The CVMFS release ships its own Node next to bin/; prefer it over whatever
# the login shell inherited (dsh's shebang is `#!/usr/bin/env node`).
DSH_PREFIX="$(cd "$(dirname "${DSH_BIN}")/.." 2>/dev/null && pwd)"
[ -n "${DSH_PREFIX}" ] && [ -d "${DSH_PREFIX}/node/bin" ] \
    && export PATH="${DSH_PREFIX}/node/bin:${PATH}"

# ---- ~/.dsh: one home shared by this job and the user's login-node dsh ----
# 用户的 $HOME 在 AFS（500MB），而 dsh 的插件和 session 会持续增长，所以首次
# 使用时把 ~/.dsh 软链到 .ink 下（workfs2/scratchfs）。是否真的躲开 AFS 取决于
# ~/.ink：存量用户的 .ink 若仍在 AFS，或软链失败，pnpm 及其 store 也会落在 AFS
# （见下方缓存段和 pnpm 段）。已存在的 ~/.dsh 一律原样尊重 —— 那是用户自己的
# 实例，不动、不迁移；只有断链（目标盘没挂、目标被删）才重指。
DSH_HOME_LINK="${HOME}/.dsh"
# ${INK_ROOT:+...} keeps an empty root from becoming "/dsh": a helper failure
# must never make the job write outside the user's tree.
DSH_TARGET="${INK_ROOT:+${INK_ROOT}/dsh}"
point_dsh_home() {
    local why="$1"
    echo "[INK] ${why}: ${DSH_HOME_LINK} -> ${DSH_TARGET}"
    # A failure here is not fatal (dsh still starts), but it must be loud:
    # the fallback is the AFS home, where sessions/plugins can exhaust quota.
    timeout 10 mkdir -p "${DSH_TARGET}" && timeout 10 chmod 700 "${DSH_TARGET}" \
        && timeout 10 ln -sfn "${DSH_TARGET}" "${DSH_HOME_LINK}" \
        || echo "[INK] WARN: cannot prepare ${DSH_TARGET}/${DSH_HOME_LINK}; dsh will use the default home (AFS?)" >&2
}

if [ -z "${DSH_TARGET}" ]; then
    echo "[INK] WARN: cannot resolve the .ink root; leaving ${DSH_HOME_LINK} untouched (may land on AFS)." >&2
elif [ -L "${DSH_HOME_LINK}" ] && [ ! -e "${DSH_HOME_LINK}" ]; then
    point_dsh_home "Repointing broken symlink"
elif [ -e "${DSH_HOME_LINK}" ]; then
    echo "[INK] Keeping existing ${DSH_HOME_LINK} -> $(readlink -f "${DSH_HOME_LINK}" 2>/dev/null)"
    echo "[INK] Note: an existing home is used as-is; plugin installs write into it (AFS quota applies)."
else
    point_dsh_home "Creating home"
fi

# Whether this job has a home worth using: one the root block above prepared, or
# a symlink an earlier deployment put there. Capture it here -- dsh's
# --dump-config below creates a plain ~/.dsh on its own, and from the second run
# on that AFS directory must not be mistaken for a managed home.
DSH_HOME_READY=
if [ -e "${DSH_HOME_LINK}" ] && { [ -n "${DSH_TARGET}" ] || [ -L "${DSH_HOME_LINK}" ]; }; then
    DSH_HOME_READY=1
fi

# ---- keep tool caches off AFS ----
# ${INK_ROOT:+...} keeps an unresolvable root from becoming /xdg. With no
# root we leave the defaults alone (they land on AFS) rather than write to /.
# The npm/pnpm caches are NOT set here: they belong next to the dsh home (see
# the pnpm section), because ~/.ink itself can sit on AFS (500 MB quota) for
# users whose .ink predates the scratchfs layout.
XDG_BASE="${INK_ROOT:+${INK_ROOT}/xdg}"
if [ -n "${XDG_BASE}" ]; then
    export XDG_DATA_HOME="${XDG_DATA_HOME:-${XDG_BASE}/data}"
    export XDG_CACHE_HOME="${XDG_CACHE_HOME:-${XDG_BASE}/cache}"
    mkdir -p "${XDG_DATA_HOME}" "${XDG_CACHE_HOME}" 2>/dev/null
else
    echo "[INK] WARN: cannot resolve the .ink root; leaving tool caches at their defaults (may land on AFS)." >&2
fi

# ---- site AI key handed over by prepare_submit ----
# The submit path writes it into the job dir; this job has the user's token,
# so merge it into the home the job actually uses.
if [ -f "${APP_PATH}/.dsh-env" ]; then
    if [ -n "${DSH_HOME_READY}" ]; then
        python3 - "${DSH_HOME_LINK}/.env" "${APP_PATH}/.dsh-env" <<'PY' || echo "[INK] WARN: could not merge the site AI key" >&2
import os, sys
env_path, handoff = sys.argv[1], sys.argv[2]
key = ""
with open(handoff, encoding="utf-8") as fh:
    for line in fh:
        if line.startswith("HEPAI_API_KEY="):
            key = line.strip().split("=", 1)[1]
            break
if key:
    text = open(env_path, encoding="utf-8").read() if os.path.exists(env_path) else ""
    out, seen = [], False
    for line in text.splitlines():
        if line.startswith("HEPAI_API_KEY="):
            if not seen:
                out.append("HEPAI_API_KEY=" + key); seen = True
            continue
        out.append(line)
    if not seen:
        out.append("HEPAI_API_KEY=" + key)
    tmp = env_path + ".tmp"
    open(tmp, "w", encoding="utf-8").write("\n".join(out) + "\n")
    os.chmod(tmp, 0o600)
    os.replace(tmp, env_path)
PY
        rm -f "${APP_PATH}/.dsh-env"
    else
        echo "[INK] WARN: no dsh home; leaving the site AI key unmerged" >&2
    fi
fi

# ---- one dsh instance per home ----
# Two FastINK jobs for the same user would write the same profiles/sessions; a
# login-node dsh is outside this lock (documented in docs/computing.md).
DSH_LOCK_FILE="${DSH_HOME_LINK}/.fastink-instance.lock"
# NOTE: never put `2>/dev/null` on the `exec` line — a redirection on `exec`
# without a command persists for the rest of the shell and would silence every
# later error. Probe writability in a subshell instead.
if command -v flock >/dev/null 2>&1 && { : >>"${DSH_LOCK_FILE}"; } 2>/dev/null; then
    exec 9>>"${DSH_LOCK_FILE}"
    flock -n -E 75 9
    _flock_rc=$?
    if [ "${_flock_rc}" -eq 75 ]; then
        echo "[INK] ERROR: another dsh instance already holds ${DSH_HOME_LINK}." >&2
        echo "[INK]        Close it (or the other job) and submit again." >&2
        exit 1
    elif [ "${_flock_rc}" -ne 0 ]; then
        echo "[INK] WARN: flock unavailable on ${DSH_HOME_LINK} (rc=${_flock_rc}); a second instance would share its state." >&2
    fi
    unset _flock_rc
else
    echo "[INK] WARN: cannot prepare a lock on ${DSH_LOCK_FILE}; a second instance would share its state." >&2
fi

# ---- HEP AI provider route ----
# The per-user key is written by prepare_submit ($DSH_HOME/.env, 0600). When it
# is present, expose HEP AI's model catalog to the user: seed a `hepai` route in
# the profile patch (the user's own layer, the file the Models page edits) with
# every chat model the platform lists, defaulting to the site's recommended one.
# A user with other providers keeps them -- only our route and their default
# model (when it points at one of ours) are touched.
#
# A home-level patch (~/.dsh/cordis.patch.yml) would be cleaner, but a patched
# entry *replaces* the whole entry config, so it would wipe the user's routes.
#
# The curated list is fetched once a day and cached in $DSH_HOME/.ink-models-v2.json;
# when the platform is unreachable the last cache (any age) is used, and with no
# cache at all we leave the existing list alone. Never blocks the job.
RECOMMENDED_MODEL="${RECOMMENDED_MODEL:-deepseek-ai/deepseek-v4.1-flash}"
RECOMMENDED_NAME="${RECOMMENDED_NAME:-DeepSeek V4.1 Flash (HEP AI)}"
# Defaults this script seeded in earlier releases: a default pointing at one of
# these is ours to move, anything else belongs to the user.
OUR_DEFAULTS="${OUR_DEFAULTS:-deepseek-ai/deepseek-v4.1-flash deepseek-v4.1-flash deepseek-v4-pro}"

seed_hepai_provider() {
    local patch="${DSH_HOME_LINK}/profiles/web/cordis.patch.yml"
    [ -n "${HEPAI_BASE_URL}" ] || return 0
    [ -f "${DSH_HOME_LINK}/.env" ] || return 0
    grep -q '^HEPAI_API_KEY=..*' "${DSH_HOME_LINK}/.env" 2>/dev/null || return 0
    [ -f "${patch}" ] || return 0

    PATCH_FILE="${patch}" \
    RECOMMENDED_MODEL="${RECOMMENDED_MODEL}" \
    RECOMMENDED_NAME="${RECOMMENDED_NAME}" \
    OUR_DEFAULTS="${OUR_DEFAULTS}" \
    HEPAI_BASE_URL="${HEPAI_BASE_URL}" \
    python3 - <<'PY' || echo "[INK] WARN: could not update the HEP AI route; leaving ${patch} as is"
import json
import os
import re
import time
import urllib.request
from pathlib import Path

patch = Path(os.environ["PATCH_FILE"])
home = patch.parents[2]  # ~/.dsh, the directory holding profiles/web/
model = os.environ["RECOMMENDED_MODEL"]
name = os.environ["RECOMMENDED_NAME"]
base = os.environ["HEPAI_BASE_URL"].rstrip("/")
route = "hepai"
our_defaults = set(os.environ["OUR_DEFAULTS"].split())
# Endpoints that cannot answer a chat completion are useless in a chat model
# picker. shortcut: name-based filter; drop it (or replace it with a probe) if
# the platform starts listing chat models with these words in their id.
NON_CHAT = re.compile(
    r"embed|tts|whisper|rerank|moderation|dall-e|stable-diffusion|sora|clip", re.I
)
CACHE_TTL = 24 * 3600
# Above this many models in our own `hepai` route the list cannot be
# hand-picked: the 2026-11 seed wrote the whole platform catalogue (~171
# entries). Other providers are never counted -- a user may legitimately have
# hundreds of models elsewhere.
FULL_CATALOG_ENTRIES = 170


def api_key():
    env = home / ".env"
    if not env.exists():
        return None
    for line in env.read_text(encoding="utf-8").splitlines():
        if line.startswith("HEPAI_API_KEY="):
            return line.split("=", 1)[1].strip()
    return None


def read_cache(cache):
    try:
        payload = json.loads(cache.read_text(encoding="utf-8"))
    except Exception:
        return None
    entries = [
        (str(m["id"]), str(m.get("name") or m["id"]))
        for m in payload.get("data", [])
        if m.get("id")
    ]
    return entries or None


def catalog():
    """Curated model list from the platform, cached for a day.

    The `recommended=true` view is the list the platform team maintains for
    clients like this one: it is a few models, not the whole vendor catalogue.
    Returns (id, display name) pairs, or None when nothing is known.
    """
    cache = home / ".ink-models-v2.json"
    if cache.exists() and time.time() - cache.stat().st_mtime < CACHE_TTL:
        entries = read_cache(cache)
        if entries:
            return entries
    key = api_key()
    if key:
        try:
            request = urllib.request.Request(
                base + "/models?info=all&object=model&recommended=true",
                headers={"Authorization": f"Bearer {key}"},
            )
            with urllib.request.urlopen(request, timeout=15) as response:
                payload = json.loads(response.read().decode("utf-8"))
            entries = [
                (str(m["id"]), str(m.get("name") or m["id"]))
                for m in payload.get("data", [])
                if m.get("id")
            ]
            if entries:
                cache.write_text(json.dumps(payload), encoding="utf-8")
                os.chmod(cache, 0o600)
                return entries
        except Exception as exc:
            print(f"[INK] HEP AI model list unavailable ({exc}); using the cached one")
    return read_cache(cache) if cache.exists() else None


def quote(value):
    return "'" + value.replace("'", "''") + "'"


def indent_of(line):
    return len(line) - len(line.lstrip(" "))


def block_end(lines, start, indent):
    """Index just past the last line of the block that opens at `start`."""
    i = start + 1
    while i < len(lines):
        if lines[i].strip() and indent_of(lines[i]) <= indent:
            break
        i += 1
    return i


def find(lines, lo, hi, pattern, indent=None):
    for i in range(lo, hi):
        if indent is not None and indent_of(lines[i]) != indent:
            continue
        if re.match(pattern, lines[i]):
            return i
    return None


def route_block(ind, entries):
    p = " " * ind
    return [
        f"{p}{route}:",
        f"{p}  displayName: HEP AI",
        f"{p}  apiKeyEnv: HEPAI_API_KEY",
        f"{p}  api: openai-completions",
        f"{p}  baseURL: {base}",
        f"{p}  compat:",
        f"{p}    thinkingFormat: deepseek",
        f"{p}  models:",
        *model_entries(ind + 4, entries),
    ]


def model_entries(ind, entries):
    p = " " * ind
    rows = []
    for mid, label in entries:
        rows += [f"{p}- id: {quote(mid)}", f"{p}  name: {quote(label)}"]
    return rows


text = patch.read_text(encoding="utf-8") if patch.exists() else ""
lines = text.splitlines()
# dsh initialises the file as its header comments plus a bare `[]`. Appending
# entries after that marker makes the document invalid YAML ("did not start
# with a document"), so drop the marker line. This also repairs files an older
# seed already broke.
kept = [line for line in lines if not (indent_of(line) == 0 and line.strip() == "[]")]
dropped_marker = len(kept) != len(lines)
lines = kept
route_ids = set()
changed = dropped_marker

ids = catalog()
if ids:
    seen = set()
    ids = [
        (mid, label)
        for mid, label in ids
        if not NON_CHAT.search(mid) and not (mid in seen or seen.add(mid))
    ]
    ids = [(mid, name if mid == model else label) for mid, label in ids]
    if model not in [mid for mid, _ in ids]:
        ids.insert(0, (model, name))
    print(f"[INK] HEP AI recommended models: {len(ids)}")
else:
    print("[INK] HEP AI model list unknown; keeping whatever the profile lists")

start = find(lines, 0, len(lines), r"- id:\s*llm-pi-ai\s*$", indent=0)
if start is None:
    _seed = ids or [(model, name)]
    lines += ["- id: llm-pi-ai", "  config:", "    providers:", *route_block(6, _seed)]
    start = len(lines) - (3 + len(route_block(6, _seed)))
    route_ids = {mid for mid, _ in _seed} if ids else set()
    changed = True

end = block_end(lines, start, 0)
providers = find(lines, start + 1, end, r"\s*providers:\s*$")
config = find(lines, start + 1, end, r"\s*config:\s*$")

if providers is None:
    _seed = ids or [(model, name)]
    if config is None:
        lines[end:end] = ["  config:", "    providers:", *route_block(6, _seed)]
    else:
        lines[config + 1:config + 1] = ["    providers:", *route_block(6, _seed)]
    route_ids = {mid for mid, _ in _seed} if ids else set()
    changed = True
else:
    p_ind = indent_of(lines[providers])
    end = block_end(lines, start, 0)
    hepai = find(lines, providers + 1, end, rf"\s*{route}:\s*$", indent=p_ind + 2)
    if hepai is None:
        _seed = ids or [(model, name)]
        insert_at = block_end(lines, providers, p_ind)
        lines[insert_at:insert_at] = route_block(p_ind + 2, _seed)
        route_ids = {mid for mid, _ in _seed} if ids else set()
        changed = True
    else:
        hepai_end = block_end(lines, hepai, p_ind + 2)
        models = find(lines, hepai + 1, hepai_end, r"\s*models:\s*$", indent=p_ind + 4)
        if models is None:
            # No list yet: seed the curated one (or at least the default).
            m_ind = p_ind + 4
            seed = ids or [(model, name)]
            lines[hepai_end:hepai_end] = [
                f"{' ' * m_ind}models:", *model_entries(m_ind + 2, seed)
            ]
            route_ids = {mid for mid, _ in seed} if ids else set()
            changed = True
        elif ids:
            # Add-only: a model the platform dropped stays in the user's list
            # because their own additions live in the same block and cannot be
            # told apart from ours.
            m_ind = indent_of(lines[models])
            models_end = block_end(lines, models, m_ind)
            present = set()
            for i in range(models + 1, models_end):
                if indent_of(lines[i]) == m_ind + 2 and lines[i].lstrip().startswith("- id:"):
                    present.add(lines[i].split("id:", 1)[1].strip().strip("'\""))
            route_ids = set(present)
            if len(present) > FULL_CATALOG_ENTRIES:
                # A list this long is the 2026-11 full-catalogue seed, not a
                # hand-picked one, so it is safe to replace wholesale. Anything
                # shorter keeps its entries (add-only below).
                rows = [f"{' ' * m_ind}models:", *model_entries(m_ind + 2, ids)]
                lines[models:models_end] = rows
                route_ids = {mid for mid, _ in ids}
                changed = True
            else:
                missing = [(mid, label) for mid, label in ids if mid not in present]
                if missing:
                    lines[models_end:models_end] = model_entries(m_ind + 2, missing)
                    route_ids |= {mid for mid, _ in missing}
                    changed = True

d_start = find(lines, 0, len(lines), r"- id:\s*agent-default-model\s*$", indent=0)
if d_start is None:
    lines += [
        "- id: agent-default-model",
        "  config:",
        f"    provider: {route}",
        f"    model: {quote(model)}",
    ]
    changed = True
else:
    d_end = block_end(lines, d_start, 0)
    current = find(lines, d_start + 1, d_end, r"\s*model:\s*\S+")
    value = None
    if current is not None:
        value = lines[current].split("model:", 1)[1].strip().strip("'\"")
    provider_i = find(lines, d_start + 1, d_end, r"\s*provider:\s*\S+")
    provider_v = None
    if provider_i is not None:
        provider_v = lines[provider_i].split("provider:", 1)[1].strip().strip("'\"")
    if value not in our_defaults and value is not None and provider_v == route:
        # A default naming a model this route no longer offers is a leftover
        # pick (the old full catalogue); it can only fail, so repair it.
        if route_ids and value not in route_ids:
            value = None
    if value is None or value in our_defaults:
        if current is None:
            lines[d_end:d_end] = [f"    model: {quote(model)}"]
        else:
            lines[current] = f"{' ' * indent_of(lines[current])}model: {quote(model)}"
        provider = find(lines, d_start + 1, d_end, r"\s*provider:\s*\S+")
        if provider is not None:
            lines[provider] = f"{' ' * indent_of(lines[provider])}provider: {route}"
        changed = True

if changed:
    patch.write_text("\n".join(lines).rstrip("\n") + "\n", encoding="utf-8")
    print(f"[INK] HEP AI route ready in {patch} (default {model})")
else:
    print(f"[INK] HEP AI route already up to date in {patch} (default {model})")
PY
}

# Initialise the profile once so the seed has a file to land in (idempotent,
# no server started).
"${DSH_BIN}" --profile web --dump-config >/dev/null 2>&1 || true
seed_hepai_provider

# ---- pnpm: what `dsh plugin add` forwards to ----
# The release ships node + npm only. Keep a user-local pnpm so the UI's plugin
# page and `dsh plugin ...` work without asking the user to install anything;
# the download happens once (a single package, ~2 s) and is then reused.
# It lives in the dsh home, not in ~/.ink/xdg: for users whose ~/.ink is a real
# directory in AFS that would spend their 500 MB quota.
# The store and npm cache grow with every plugin install (hundreds of MB), so
# they live next to the pnpm binary in the dsh home rather than in .ink/xdg.
# Only when we have a home to put them in; otherwise the AFS home must stay
# untouched, as the warning above promises.
if [ -n "${DSH_HOME_READY}" ]; then
    export npm_config_cache="${npm_config_cache:-${DSH_HOME_LINK}/.npm-cache}"
    export npm_config_store_dir="${npm_config_store_dir:-${DSH_HOME_LINK}/.pnpm-store}"
    mkdir -p "${npm_config_cache}" "${npm_config_store_dir}" 2>/dev/null || true
fi

# Bump the major here: it decides the lockfile format the profile gets. The
# managed copy is reinstalled when it no longer matches, so existing homes
# follow along; a pnpm already on PATH is left alone.
PNPM_VERSION="${PNPM_VERSION:-10}"
PNPM_PREFIX="${DSH_HOME_LINK}/.pnpm"
PNPM_BIN="${PNPM_PREFIX}/node_modules/.bin/pnpm"
if ! command -v pnpm >/dev/null 2>&1; then
    if [ -n "${DSH_HOME_READY}" ]; then
        need_pnpm=
        case "$("${PNPM_BIN}" --version 2>/dev/null)" in
            "${PNPM_VERSION}"|"${PNPM_VERSION}".*) ;;  # already at the requested version
            *) need_pnpm=1 ;;
        esac
        if [ -n "${need_pnpm}" ] && command -v npm >/dev/null 2>&1; then
            echo "[INK] Installing pnpm@${PNPM_VERSION} for plugin management..."
            npm install --prefix "${PNPM_PREFIX}" --no-audit --no-fund \
                --registry "${PNPM_REGISTRY:-https://registry.npmmirror.com}" "pnpm@${PNPM_VERSION}" \
                >/dev/null 2>&1 || echo "[INK] WARN: pnpm install failed; dsh plugin add will fail"
        fi
    fi
    # Outside the guard: an existing ~/.dsh pnpm is still usable, and a missing
    # one stays visible in the log even when the .ink root is unknown.
    [ -x "${PNPM_BIN}" ] && export PATH="$(dirname "${PNPM_BIN}"):${PATH}"
    [ -x "${PNPM_BIN}" ] || echo "[INK] WARN: no pnpm on PATH; dsh plugin add will fail"
fi

# ---- keep the profile on the runtime's version ----
# `dsh plugin add` writes exact versions into profiles/web/package.json while
# the runtime comes from CVMFS and moves on its own. A plugin left at an older
# exact pin is *disabled* by dsh's compatibility guard instead of loaded, which
# silently removes the feature it provided (0.2.2-rc.5 dropped the session list
# that way). Bump the direct @deepseek-ai deps once per version change.
refresh_profile_for_runtime() {
    local profile="${DSH_HOME_LINK}/profiles/web"
    local manifest="${profile}/package.json"
    local marker="${profile}/.ink-bumped"
    local runtime_version pkg version plan failed=""
    [ -f "${manifest}" ] || return 0
    plan="$(python3 - "${manifest}" <<'PY'
import json, sys
deps = json.load(open(sys.argv[1])).get("dependencies") or {}
for name, ver in sorted(deps.items()):
    if name.startswith("@deepseek-ai/dsh"):
        print(f"{name} {ver}")
PY
)" || return 0
    [ -n "${plan}" ] || return 0
    runtime_version="$("${DSH_BIN}" --version 2>/dev/null | head -1)"
    [ -n "${runtime_version}" ] || return 0
    # One attempt per runtime version per TTL: a failed bump (registry down,
    # version never published) must not block every start for 180 s a package,
    # but a transient failure must not suppress the retry forever either.
    local now mver mtime
    now="$(date +%s)"
    if [ -f "${marker}" ]; then
        # read returns 1 when the last line has no newline; the values are set
        # either way, and the marker is ours to rewrite.
        read -r mver mtime <"${marker}" 2>/dev/null || true
        if [ "${mver:-}" = "${runtime_version}" ] \
                && [ "$(( now - ${mtime:-0} ))" -lt "${BUMP_RETRY_SECONDS:-43200}" ]; then
            return 0
        fi
    fi
    command -v pnpm >/dev/null 2>&1 || {
        echo "[INK] WARN: no pnpm; leaving profile pins as they are" >&2
        return 0
    }
    while read -r action pkg version; do
        [ -n "${pkg}" ] || continue
        if [ "${action}" = "skip" ]; then
            echo "[INK] profile plugin ${pkg}@${version} is newer than dsh ${runtime_version}; leaving it" >&2
            continue
        fi
        echo "[INK] profile plugin ${pkg}@${version} predates dsh ${runtime_version}; updating"
        # Not $DSH_LOG: that file is truncated when the server starts below.
        if ! timeout 180 "${DSH_BIN}" plugin --profile web add "${pkg}@${runtime_version}" \
                >"${profile}/.ink-plugin.log" 2>&1; then
            failed="${failed} ${pkg}@${version}"
            tail -2 "${profile}/.ink-plugin.log" >&2 || true
        fi
    done <<< "$(python3 - "${manifest}" "${runtime_version}" <<'PY'
import json, sys

manifest, runtime = sys.argv[1], sys.argv[2]


def core(v):
    return v.split("-", 1)[0]


def core_key(v):
    out = []
    for part in core(v).split("."):
        out.append(int(part) if part.isdigit() else 0)
    return out


def pre(v):
    return v.split("-", 1)[1] if "-" in v else None


def pre_key(v):
    key = []
    for part in (pre(v) or "").split("."):
        key.append(int(part) if part.isdigit() else part)
    return key


def is_older(pin, run):
    if core_key(pin) != core_key(run):
        return core_key(pin) < core_key(run)
    # Same core: semver ranks a pre-release below its final release. Comparing
    # the strings ("0.2.2" < "0.2.2-rc.5") gets this backwards, so decide it
    # explicitly before falling back to the rc number.
    p_pin, p_run = pre(pin), pre(run)
    if p_pin is None:
        return False
    if p_run is None:
        return True
    try:
        return pre_key(pin) < pre_key(run)
    except TypeError:
        return False


deps = json.load(open(manifest)).get("dependencies") or {}
for name, ver in sorted(deps.items()):
    if not name.startswith("@deepseek-ai/dsh") or ver == runtime:
        continue
    print(("bump" if is_older(ver, runtime) else "skip"), name, ver)
PY
)"
    if [ -n "${failed}" ]; then
        printf '%s %s\n' "${runtime_version}" "${now}" >"${marker}" 2>/dev/null || true
        echo "[INK] WARN: could not update${failed} (see ${profile}/.ink-plugin.log)." >&2
        echo "[INK]       retrying after ${BUMP_RETRY_SECONDS:-43200}s or when the runtime changes; delete ${marker} to retry now" >&2
        echo "[INK]       dsh disables a mismatched plugin row; to drop one: dsh plugin --profile web remove <pkg>" >&2
    fi
}
refresh_profile_for_runtime

# ---- HEP AI key: export + preflight ----
# dsh reads the key from $DSH_HOME/.env (credential fallback) or the process
# environment; exporting it here makes both paths see the same value, and the
# preflight turns "the model reported an auth error" into one line in the job
# log -- the difference between a bad/rotated key and a node that cannot reach
# the platform is otherwise invisible without the browser.
if [ -z "${HEPAI_BASE_URL}" ]; then
    echo "[INK] HEP AI preflight: skipped (no site AI base URL)"
elif [ -f "${DSH_HOME_LINK}/.env" ]; then
    _hepai_key="$(sed -n 's/^HEPAI_API_KEY=//p' "${DSH_HOME_LINK}/.env" 2>/dev/null | head -1)"
    if [ -n "${_hepai_key}" ]; then
        export HEPAI_API_KEY="${_hepai_key}"
        # The header goes through a 0600 curl config: a --header argument would
        # put the user's key in the process list for the whole probe.
        _probe="$(umask 077; mktemp)"
        _curlc="$(umask 077; mktemp)"
        printf 'header = "Authorization: Bearer %s"\n' "${HEPAI_API_KEY}" > "${_curlc}"
        _code="$(curl -s -o "${_probe}" -w '%{http_code}' -m 10 \
            -K "${_curlc}" "${HEPAI_BASE_URL}/models" 2>/dev/null || true)"
        echo "[INK] HEP AI preflight: ${_code:-no-response} (key len ${#HEPAI_API_KEY})"
        if [ "${_code}" != "200" ]; then
            echo "[INK]        body: $(head -c 200 "${_probe}" 2>/dev/null)"
        fi
        rm -f "${_probe}" "${_curlc}"
        unset _hepai_key _probe _curlc _code
    else
        echo "[INK] HEP AI preflight: skipped (no HEPAI_API_KEY in ${DSH_HOME_LINK}/.env)"
    fi
else
    echo "[INK] HEP AI preflight: skipped (no ${DSH_HOME_LINK}/.env; the model will report an auth error)"
fi

# ---- start dsh web on this node's concrete IP ----
case "${DSH_BIND_IP}" in
    ""|127.*)
        echo "[INK] ERROR: no routable node IP (hostname -i => '${DSH_BIND_IP}'); dsh refuses wildcard binds." >&2
        exit 1
        ;;
esac

TRUSTED_ARGS=()
[ -n "${DSH_TRUSTED_HOST}" ] && TRUSTED_ARGS=(--trusted-host "${DSH_TRUSTED_HOST}")

redact() {
    sed 's/token=[^ &"]*/token=REDACTED/g'
}

# Traps go in BEFORE the child exists: a condor_rm in the window between
# starting dsh and installing the trap would otherwise leave it holding the
# port and the ~/.dsh flock. Empty pids are tolerated.
APP_PID=""
WATCHDOG_PID=""
_cleanup() {
    [ -n "${APP_PID}" ] && kill "${APP_PID}" 2>/dev/null
    [ -n "${WATCHDOG_PID}" ] && kill "${WATCHDOG_PID}" 2>/dev/null
    return 0
}
# A handler that only kills children and returns lets the script carry on:
# bash resumes after the trap, so a condor_rm during startup would be swallowed
# and dsh would still be launched. Exit from the signal handler; the EXIT trap
# does the cleanup once. Mirrors shell.sh:945-957.
trap _cleanup EXIT
trap 'exit 143' TERM
trap 'exit 130' INT

# A fixed port is required: with --public-url dsh prints the public URL, not
# its listener port, so the port can no longer be parsed from the banner.
# get_free_port's ss check races with other jobs on the same node, so retry
# with a fresh port instead of failing the job (same as opencode).
start_dsh() {
    APP_PORT="$(get_free_port)"
    # $(id -un) rather than $USER: with getenv=True the user's environment can
    # override USER and desync the URL from connect()'s uid->username.
    APP_USER="$(id -un)"
    # Root route: the proxy entry is already <origin>/ (origin carries the
    # proxy port), so the public URL must not add the path segments.
    if [ "${DSH_ROUTE}" = "root" ]; then
        PUBLIC_URL="${DSH_ORIGIN}/"
    else
        PUBLIC_URL="${DSH_ORIGIN}/dsh/${APP_RUN_HOST}/${APP_PORT}/${APP_USER}/"
    fi
    # Append, never truncate: on the final failure the whole attempt history
    # (each with its own port and error) is what explains the job.
    echo "=== dsh attempt ${_attempt} (port ${APP_PORT}) ===" >>"${DSH_LOG}"
    "${DSH_BIN}" web --host "${DSH_BIND_IP}" --port "${APP_PORT}" --no-open \
        --public-url "${PUBLIC_URL}" "${TRUSTED_ARGS[@]}" \
        >>"${DSH_LOG}" 2>&1 &
    APP_PID=$!
    # Banner with --public-url:
    #   dsh web: https://<site>/dsh/<node>/<port>/<user>/?token=<token>
    URL=""
    for _i in $(seq 1 "${DSH_START_TIMEOUT:-120}"); do
        # Read before checking liveness: dsh may print the banner and exit
        # (crash) in the same breath, and the banner is still what we need.
        # tail -1: earlier attempts' banners stay in the log above this one.
        URL="$(sed -n 's/^dsh web: \([a-z][a-z]*:\/\/[^ "]*\).*/\1/p' "${DSH_LOG}" 2>/dev/null | tail -1)"
        [ -n "${URL}" ] && return 0
        kill -0 "${APP_PID}" 2>/dev/null || return 1
        sleep 1
    done
    return 1
}

STARTED=0
: >"${DSH_LOG}"
for attempt in 1 2 3; do
    _attempt="${attempt}"
    if start_dsh; then
        STARTED=1
        break
    fi
    echo "[INK] WARN: dsh did not start on port ${APP_PORT} (attempt ${attempt}/3); retrying with a new port." >&2
    kill "${APP_PID}" 2>/dev/null
    wait "${APP_PID}" 2>/dev/null
done

if [ "${STARTED}" != "1" ]; then
    echo "[INK] ERROR: dsh did not report a listening URL after 3 attempts." >&2
    echo "[INK]        dsh home was ${DSH_HOME_LINK} -> $(readlink "${DSH_HOME_LINK}" 2>/dev/null || echo "(default)")." >&2
    echo "[INK]        If another dsh instance (login node or an earlier job) shares this home it may hold state." >&2
    tail -20 "${DSH_LOG}" 2>/dev/null | redact >&2
    exit 1
fi

# The port is ours (--port above); only the token comes from the banner. Take
# everything after it so a future charset (+, /, =, %) is not truncated.
TOKEN="$(printf '%s' "${URL}" | sed -n 's/.*[?&]token=\([^& "]*\).*/\1/p')"
if [ -z "${TOKEN}" ]; then
    echo "[INK] ERROR: cannot parse dsh banner: $(printf '%s' "${URL}" | redact)" >&2
    exit 1
fi

# The proxy dials APP_RUN_HOST; make sure dsh really listens on that address.
_ss="${SS_CMD:-ss}"
if command -v "${_ss}" >/dev/null 2>&1; then
    _listen="$("${_ss}" -ltn 2>/dev/null)"
    _listen_rc=$?
    if [ "${_listen_rc}" -ne 0 ]; then
        # Probe failed (not "nothing listening"): same policy as dsh_active —
        # a broken tool must not fail an otherwise healthy job.
        echo "[INK] WARN: cannot run '${_ss} -ltn' (rc=${_listen_rc}); skipping the listener check." >&2
    elif ! printf '%s\n' "${_listen}" | awk -v ep="${DSH_BIND_IP}:${APP_PORT}" '$4 == ep { found = 1 } END { exit(found ? 0 : 1) }'; then
        echo "[INK] ERROR: dsh is not listening on ${DSH_BIND_IP}:${APP_PORT}; the proxy would dial a dead port." >&2
        printf '%s\n' "${_listen}" | grep ":${APP_PORT}\b" >&2
        exit 1
    fi
    unset _listen _listen_rc
fi
unset _ss

# PUBLIC_URL records which entry this process actually advertises. connect()
# must use it verbatim: the site config can flip to the port entry while an
# older job is still running with the path authority, and dsh rejects a
# request whose Host is not the one it was started with.
if [ -d "${APP_LOGIN_INFO}" ] \
   || ! /bin/echo "{\"HOST\": \"${APP_RUN_HOST}\", \"PORT\": \"${APP_PORT}\", \"TOKEN\": \"${TOKEN}\", \"JOB_ID\": \"${JOB_ID}\", \"PUBLIC_URL\": \"${PUBLIC_URL}\"}" > "${APP_LOGIN_INFO}"; then
    echo "[INK] ERROR: cannot write ${APP_LOGIN_INFO}; connect() would return 500." >&2
    exit 1
fi

# start_keywords in the JobApp matches this line.
ink_set_deadlines
echo "[INK] dsh harness listening on ${DSH_BIND_IP}:${APP_PORT}"
echo "[INK] DeepSeek init ${INK_INIT_HOURS}h, deadline: $(date -d @${DEADLINE} '+%F %T')"
echo "[INK] dsh home: ${DSH_HOME_LINK} -> $(readlink "${DSH_HOME_LINK}" 2>/dev/null || echo "(not a symlink; dsh default)")"
echo "[INK] public url: ${PUBLIC_URL}"

# A user reading/typing in the browser produces no CPU load; an established
# connection to our port is the closest cheap signal that the tab is open.
dsh_active() {
    local ss="${SS_CMD:-ss}" out
    # An unavailable/failing probe must read as "active": killing a session the
    # user is still using is worse than keeping an idle one alive one more cycle.
    command -v "${ss}" >/dev/null 2>&1 || return 0
    out="$("${ss}" -tn 2>/dev/null)" || return 0
    printf '%s\n' "${out}" | awk -v p=":${APP_PORT}" '
        $1 == "ESTAB" && substr($4, length($4) - length(p) + 1) == p { found = 1 }
        END { exit(found ? 0 : 1) }'
}
export -f dsh_active

# ---- mirror the startup log once (bounded; the token line is redacted) ----
# A long-lived `tail -f` would grow the Condor .out unbounded over a 168 h
# session; dsh.log (0600) keeps the full text for diagnosis.
redact < "${DSH_LOG}" 2>/dev/null

ink_watchdog "${APP_PID}" "dsh" dsh_active &
WATCHDOG_PID=$!

wait "${APP_PID}"
EXIT_CODE=$?
kill "${WATCHDOG_PID}" 2>/dev/null
exit ${EXIT_CODE}
