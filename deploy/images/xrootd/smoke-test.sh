#!/usr/bin/env bash
# Smoke-test the fastink-xrootd image:
#   - multiuser plugin is loaded
#   - a normal user can create a job directory owned by that user
#   - root requests are rejected (the plugin supports normal users only)
#   - `xrdfs ls -l` matches the layouts fastink-code parses (normal and
#     shortened, with the mode width each one branches on)
#   - the /opt -> /etc proxy config copy branch works
#   - a cmsd-wrapped proxy config fails fast
set -euo pipefail

LEGACY=0
if [[ "${1:-}" == "--legacy" ]]; then
    LEGACY=1
    shift
fi
IMAGE="${1:-fastink-xrootd:test}"
NAME="fastink-xrootd-smoke-$$"
BASE="$(mktemp -d /tmp/fastink-xrootd-smoke.XXXXXX)"

cleanup() {
    local rc=$?
    if [[ $rc -ne 0 ]]; then
        echo "--- container logs ---" >&2
        docker logs "$NAME" 2>&1 | tail -80 >&2 || true
        echo "--- xrootd logs ---" >&2
        for log in /var/log/xrootd/xrootd.log /var/log/xrootd/proxy/xrootd.log; do
            docker exec "$NAME" sh -c "echo '== $log'; tail -80 $log" 2>&1 >&2 || true
        done
    fi
    docker rm -f "$NAME" "$NAME-cmsd" >/dev/null 2>&1 || true
    rm -rf "$BASE"
    exit "$rc"
}
trap cleanup EXIT

mkdir -p "$BASE"/{etc-init,xrootd,home/testuser}

# GID 208 mirrors IHEP's dyw primary group; it is below osg-multiuser's
# upstream 500 floor, which used to reject the account.
cat > "$BASE/etc-init/passwd" <<'EOF'
root:x:0:0:root:/root:/bin/bash
xrootd:x:379:978:XRootD runtime user:/var/spool/xrootd:/sbin/nologin
testuser:x:1500:208::/home/testuser:/bin/bash
EOF
cat > "$BASE/etc-init/group" <<'EOF'
root:x:0:
xrootd:x:978:
dyw:x:208:
EOF
cat > "$BASE/etc-init/shadow" <<'EOF'
root:*:19000:0:99999:7:::
xrootd:!:19000:0:99999:7:::
testuser:*:19000:0:99999:7:::
EOF
cat > "$BASE/etc-init/gshadow" <<'EOF'
root:!::
xrootd:!::
testuser:!::
EOF
chown 1500:208 "$BASE/home/testuser"
chmod 700 "$BASE/home/testuser"
printf '/home/\n' > "$BASE/vo-list.cfg"

cat > "$BASE/xrootd-proxy.cfg" <<'EOF'
xrd.port 1098
oss.localroot /xrootd
all.export / stage
all.role server
xrootd.seclib libXrdSec.so
sec.protocol unix
sec.protbind * only unix
all.adminpath /var/spool/xrootd
all.pidpath /run/xrootd
xrootd.trace all debug
ofs.trace all debug
xrd.trace all debug
sec.trace all debug
continue /etc/xrootd/config.d/
EOF

CONFIG_MOUNT="$BASE/xrootd-proxy.cfg:/opt/fastink-xrootd/xrootd-proxy.cfg:ro"
if [[ "$LEGACY" == "1" ]]; then
    # Match the compose command: old image has no /opt copy, so the wrapper
    # copies it to /etc and then execs /srv/run.sh.
    ENTRYPOINT=(--entrypoint sh)
    COMMAND=(-c "mkdir -p /xrootd && chown xrootd:xrootd /xrootd && if [ ! -f /etc/xrootd/xrootd-proxy.cfg ]; then cp /opt/fastink-xrootd/xrootd-proxy.cfg /etc/xrootd/xrootd-proxy.cfg; fi; exec /srv/run.sh")
else
    ENTRYPOINT=()
    COMMAND=()
fi

docker run -d --name "$NAME" \
    --cap-add SETUID --cap-add SETGID --cap-add DAC_OVERRIDE \
    -v "$BASE/etc-init:/etc-init" \
    -v "$BASE/xrootd:/xrootd" \
    -v "$BASE/home:/home" \
    -v "$CONFIG_MOUNT" \
    -v "$BASE/vo-list.cfg:/etc/xrootd/vo-list.cfg:ro" \
    -e XC_ENABLE_MULTIUSER=1 \
    "${ENTRYPOINT[@]}" "$IMAGE" "${COMMAND[@]}" >/dev/null

# Wait until a normal user can reach the export root.
for _ in $(seq 1 30); do
    if docker exec -u 1500 "$NAME" sh -c 'xrdfs root://localhost:1098 ls / >/dev/null 2>&1'; then
        break
    fi
    sleep 1
done

plugin_loaded=0
for log in /var/log/xrootd/xrootd.log /var/log/xrootd/proxy/xrootd.log; do
    if docker exec "$NAME" sh -c "grep -q 'Plugin loaded osg-multiuser' $log 2>/dev/null"; then
        plugin_loaded=1
        break
    fi
done
if [[ "$plugin_loaded" != "1" ]]; then
    echo "ERROR: multiuser plugin did not load" >&2
    exit 1
fi

docker exec -u 1500 "$NAME" sh -c \
    'xrdfs root://localhost:1098 mkdir -p /home/testuser/.ink/Jobs/htcondor/smoke'

owner="$(stat -c %u "$BASE/home/testuser/.ink/Jobs/htcondor/smoke")"
if [[ "$owner" != "1500" ]]; then
    echo "ERROR: job dir owner is $owner, expected 1500" >&2
    exit 1
fi

docker exec -u 1500 "$NAME" sh -c \
    'touch /home/testuser/.ink/Jobs/htcondor/smoke/probe'

if docker exec "$NAME" sh -c 'xrdfs root://localhost:1098 ls / >/dev/null 2>&1'; then
    echo "ERROR: root request unexpectedly succeeded" >&2
    exit 1
fi

# fastink-code parses `xrdfs ls -l`, and xrootd has already changed that shape
# once (6.x appended a zone column). Assert the layouts the app knows so a
# release cannot ship a server whose listing it cannot read.
docker exec -u 1500 "$NAME" sh -c 'printf abc > /home/testuser/smoke-ls'
long_line="$(docker exec -u 1500 "$NAME" sh -c 'xrdfs root://localhost:1098 ls -l /home/testuser/smoke-ls')"
read -r -a long_fields <<< "$long_line"
long_n=${#long_fields[@]}
if [[ "$long_n" != 7 && "$long_n" != 8 ]]; then
    echo "ERROR: unexpected ls -l layout ($long_n fields): $long_line" >&2
    exit 1
fi
if [[ "${long_fields[long_n-1]}" != "/home/testuser/smoke-ls" || "${#long_fields[0]}" != 10 || "${long_fields[0]:0:1}" != "-" || ! "${long_fields[3]}" =~ ^[0-9]+$ ]]; then
    echo "ERROR: ls -l fields drifted: $long_line" >&2
    exit 1
fi

# An owner without an account shortens the listing; the app supports that shape
# too (5 fields, or 6 from xrootd 6 with the zone).
printf abc > "$BASE/home/testuser/smoke-short"
chown 4242:4242 "$BASE/home/testuser/smoke-short"
short_line="$(docker exec -u 1500 "$NAME" sh -c 'xrdfs root://localhost:1098 ls -l /home/testuser/smoke-short')"
read -r -a short_fields <<< "$short_line"
short_n=${#short_fields[@]}
if [[ "$short_n" != 5 && "$short_n" != 6 ]]; then
    echo "ERROR: unexpected shortened ls -l layout ($short_n fields): $short_line" >&2
    exit 1
fi
if [[ "${short_fields[short_n-1]}" != "/home/testuser/smoke-short" || "${#short_fields[0]}" != 4 || ! "${short_fields[short_n-2]}" =~ ^[0-9]+$ ]]; then
    echo "ERROR: shortened ls -l fields drifted: $short_line" >&2
    exit 1
fi

# Both paths must end with the config at /etc: the new image copies it in
# run.sh; the old image gets it from the compose wrapper above.
if ! docker exec "$NAME" sh -c 'test -f /etc/xrootd/xrootd-proxy.cfg'; then
    echo "ERROR: proxy config was not copied to /etc" >&2
    exit 1
fi
if ! docker exec "$NAME" sh -c "grep -q '^all.export / stage$' /etc/xrootd/xrootd-proxy.cfg"; then
    echo "ERROR: copied proxy config does not contain the template default stage" >&2
    exit 1
fi

if [[ "$LEGACY" != "1" ]]; then
    # A legacy cmsd-wrapped config must fail fast instead of silently serving
    # without the multiuser plugin.
    cat > "$BASE/cmsd-proxy.cfg" <<'EOF'
if exec cmsd
    all.role server
    xrd.port 1213
else
    xrd.port 1098
    oss.localroot /xrootd
    all.export /
    all.role server
    xrootd.seclib libXrdSec.so
    sec.protocol unix
    sec.protbind * only unix
    continue /etc/xrootd/config.d/
fi
EOF
    set +e
    docker run --rm --name "$NAME-cmsd" \
        --cap-add SETUID --cap-add SETGID --cap-add DAC_OVERRIDE \
        -v "$BASE/etc-init:/etc-init" \
        -v "$BASE/xrootd:/xrootd" \
        -v "$BASE/home:/home" \
        -v "$BASE/cmsd-proxy.cfg:/opt/fastink-xrootd/xrootd-proxy.cfg:ro" \
        -v "$BASE/vo-list.cfg:/etc/xrootd/vo-list.cfg:ro" \
        -e XC_ENABLE_MULTIUSER=1 \
        "$IMAGE" >"$BASE/cmsd.out" 2>&1
    cmsd_rc=$?
    set -e
    if [[ "$cmsd_rc" -eq 0 ]] || ! grep -q "cmsd-wrapped" "$BASE/cmsd.out"; then
        echo "ERROR: cmsd-wrapped config did not fail fast" >&2
        cat "$BASE/cmsd.out" >&2
        exit 1
    fi
fi

if [[ "$LEGACY" == "1" ]]; then
    docker exec "$NAME" bash -c 'exec 3<>/dev/tcp/127.0.0.1/1098' || {
        echo "ERROR: xrootd is not listening on 1098" >&2
        exit 1
    }
else
    # The image HEALTHCHECK itself must become healthy.
    status=""
    for _ in $(seq 1 30); do
        status="$(docker inspect -f '{{.State.Health.Status}}' "$NAME")"
        [[ "$status" == "healthy" ]] && break
        sleep 2
    done
    if [[ "$status" != "healthy" ]]; then
        echo "ERROR: healthcheck status is $status" >&2
        exit 1
    fi
fi

echo "smoke test OK: $IMAGE"
